"""Spec023: immutable complete economic history capture."""

from datetime import datetime, timezone

import pytest

from fred_pipeline.economic_feed import EconomicFeedError
from fred_pipeline.economic_history import build_history_capture

NOW = datetime(2026, 12, 5, 4, 45, tzinfo=timezone.utc)


def event(**updates):
    return {
        "source": "fred",
        "series_id": "SOFR",
        "observation_date": "2026-12-03",
        "realtime_start": "2026-12-04",
        "ingested_at": "2026-12-04T14:00:00Z",
        "observation_event_id": "a" * 64,
        "row_hash": "b" * 64,
        "is_missing": False,
        "is_deleted": False,
        "value": 5.0,
        **updates,
    }


def build(rows):
    return build_history_capture(
        rows, selection_at=NOW, required_series=("SOFR",), audit_run_id="SIM-AUDIT"
    )


def test_AC_001_complete_revisions_and_withdrawal_are_preserved():
    withdrawal = event(
        observation_event_id="c" * 64,
        ingested_at="2026-12-05T03:00:00Z",
        is_deleted=True,
        value=None,
    )
    result = build([event(), withdrawal])
    assert [row["status"] for row in result["rows"]] == ["ok", "withdrawn"]
    assert [row["revision_sequence"] for row in result["rows"]] == [0, 1]
    assert result == build([withdrawal, event()])
    assert result["rows"][1]["rate_pct"] is None
    assert len(result["capture_hash"]) == 64


def test_AC_001_revision_order_uses_instants_across_timestamp_precision():
    later = event(
        observation_event_id="c" * 64,
        ingested_at="2026-12-04T14:00:00.000001Z",
        is_deleted=True,
        value=None,
    )
    result = build([later, event()])
    assert [row["status"] for row in result["rows"]] == ["ok", "withdrawn"]


@pytest.mark.parametrize(
    "updates",
    [
        {"realtime_start": None},
        {"realtime_start": "2026-12-06"},
        {"ingested_at": "2026-12-06T14:00:00Z"},
        {"value": float("nan")},
        {"observation_event_id": None},
        {"row_hash": "invalid"},
        {"source": "unknown"},
        {"series_id": "UNKNOWN"},
    ],
)
def test_AC_002_invalid_source_refuses(updates):
    with pytest.raises(EconomicFeedError):
        build([event(**updates)])


def test_AC_002_duplicate_ambiguous_and_oversized_history_refuse():
    for rows in (
        [event(), event()],
        [event(), event(observation_event_id="d" * 64)],
        [event()] * 4097,
    ):
        with pytest.raises(EconomicFeedError):
            build(rows)


def test_AC_001_capture_only_manifest_preserves_real_local_event_identity():
    row = event(series_id="SOFR90DAYAVG", realtime_start="")
    capture = build_history_capture(
        [row],
        selection_at=NOW,
        required_series=("SOFR90DAYAVG",),
        audit_run_id="SIM",
        capture_only_series=("SOFR90DAYAVG",),
    )
    assert capture["rows"][0]["revision_basis"] == "capture"
    assert "provider_revision_date" not in capture["rows"][0]
    assert capture["rows"][0]["revision_id"] == row["observation_event_id"]


def test_AC_002_mixed_provider_capture_withdrawal_cannot_resurrect_numeric_data():
    old = event(series_id="SOFR90DAYAVG")
    withdrawal = event(
        series_id="SOFR90DAYAVG",
        realtime_start="",
        is_deleted=True,
        observation_event_id="d" * 64,
        ingested_at="2026-12-05T03:00:00Z",
    )
    with pytest.raises(EconomicFeedError, match="mixed revision bases"):
        build_history_capture(
            [old, withdrawal],
            selection_at=NOW,
            required_series=("SOFR90DAYAVG",),
            audit_run_id="SIM",
            capture_only_series=("SOFR90DAYAVG",),
        )


@pytest.mark.parametrize(
    "audited,failed,succeeded", [(False, 0, 1), (True, 1, 0), (True, 0, 0)]
)
def test_AC_003_incomplete_audit_never_publishes(
    monkeypatch, audited, failed, succeeded
):
    from types import SimpleNamespace
    import fred_pipeline.economic_history as history
    import fred_pipeline.pipeline as pipeline

    class Pipeline:
        def __init__(self, *_args, **kwargs):
            assert kwargs["safe_errors"] and not kwargs["plan_notifications"]
            self._audit_persisted = audited

        def run(self, _specs, **kwargs):
            assert not kwargs["build_gold_layer"] and not kwargs["skip_not_due"]
            return SimpleNamespace(
                series_failed=failed, series_succeeded=succeeded, run_id="SIM"
            )

    monkeypatch.setattr(pipeline, "FredPipeline", Pipeline)
    monkeypatch.setattr(
        history, "_capture_and_publish", lambda *_a, **_kw: pytest.fail("published")
    )
    warehouse = SimpleNamespace(sync_meta=lambda _manifests: None, _pg_conn=None)
    with pytest.raises(EconomicFeedError, match="complete audited"):
        history.refresh_history(None, warehouse, required_series=("SOFR",))


@pytest.mark.parametrize("fail_after_delete", [False, True])
def test_AC_003_transactional_capture_and_rollback_contract(
    monkeypatch, fail_after_delete
):
    from contextlib import contextmanager
    from types import SimpleNamespace
    from psycopg.pq import TransactionStatus
    import fred_pipeline.economic_history as history

    class Clock(datetime):
        @classmethod
        def now(cls, _zone):
            return NOW

    class Connection:
        info = SimpleNamespace(transaction_status=TransactionStatus.IDLE)

        def __init__(self):
            self.accepted = "prior-complete-capture"
            self.statements = []

        @contextmanager
        def transaction(self):
            prior = self.accepted
            try:
                yield
            except Exception:
                self.accepted = prior
                raise

        def execute(self, sql, params=None):
            self.statements.append(sql)
            if "FROM silver.fred_observation_history" in sql:
                return SimpleNamespace(fetchall=lambda: [event()])
            if sql.startswith("SELECT selection_at"):
                return SimpleNamespace(fetchone=lambda: None)
            if sql.startswith("DELETE"):
                self.accepted = None
            if sql.startswith("INSERT"):
                if fail_after_delete:
                    raise RuntimeError("SIM failure after deletion")
                self.accepted = params[2]
            return None

    monkeypatch.setattr(history, "datetime", Clock)
    connection = Connection()
    if fail_after_delete:
        with pytest.raises(RuntimeError, match="SIM failure"):
            history._capture_and_publish(
                connection, required_series=("SOFR",), audit_run_id="SIM"
            )
        assert connection.accepted == "prior-complete-capture"
    else:
        capture = history._capture_and_publish(
            connection, required_series=("SOFR",), audit_run_id="SIM"
        )
        assert capture["capture_hash"] in connection.accepted
    assert any("IN SHARE MODE" in sql for sql in connection.statements)
    assert not any("economic_rate_snapshot" in sql for sql in connection.statements)


def test_AC_002_catalog_and_index_predicate_remain_aligned():
    from pathlib import Path
    from fred_pipeline.economic_feed import load_catalog
    from fred_pipeline.economic_history import HISTORY_SERIES

    assert set(HISTORY_SERIES) == set(load_catalog())
    sql = Path("specs/spec023/history_index.sql").read_text()
    assert all("'" + series + "'" in sql for series in HISTORY_SERIES)


def test_AC_099_cli_missing_injected_connection_is_safe(monkeypatch, capsys):
    import json
    import logging
    import sys
    from fred_pipeline.economic_history import main

    monkeypatch.delenv("SIM_MISSING_HISTORY_DSN", raising=False)
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "economic-history",
            "--series",
            "SOFR",
            "OBFR",
            "--dsn-env",
            "SIM_MISSING_HISTORY_DSN",
        ],
    )
    previous_logging = logging.root.manager.disable
    try:
        assert main() == 1
    finally:
        logging.disable(previous_logging)
    output = json.loads(capsys.readouterr().out)
    assert output == {
        "status": "failed",
        "reason": "explicit warehouse DSN environment input is required",
    }


def test_AC_003_live_capture_failure_preserves_previous_complete_payload():
    """Explicitly opt-in PostgreSQL rollback check, separate from mock contract evidence."""
    import json
    import os
    import psycopg
    from psycopg.rows import dict_row
    from fred_pipeline.economic_history import _capture_and_publish

    dsn = os.environ.get("ECONOMIC_HISTORY_TEST_DSN")
    if not dsn:
        pytest.skip("explicit ECONOMIC_HISTORY_TEST_DSN and accepted capture required")
    with psycopg.connect(dsn, row_factory=dict_row, connect_timeout=5) as connection:
        before = connection.execute(
            "SELECT * FROM gold.economic_rate_history_capture WHERE slot=1"
        ).fetchone()
        if before is None:
            pytest.skip("accepted history capture required")
        connection.rollback()
        capture = json.loads(before["payload"])

        class FailureAfterDelete:
            @property
            def info(self):
                return connection.info

            def transaction(self):
                return connection.transaction()

            def execute(self, sql, params=None):
                if sql.startswith("INSERT INTO gold.economic_rate_history_capture"):
                    raise RuntimeError("SIM injected history publication failure")
                return connection.execute(sql, params)

        with pytest.raises(RuntimeError, match="SIM injected"):
            _capture_and_publish(
                FailureAfterDelete(),
                required_series=capture["requested_series"],
                audit_run_id=capture["audit_run_id"],
                capture_only_series=tuple(
                    {
                        row["series_id"]
                        for row in capture["rows"]
                        if row.get("revision_basis") == "capture"
                    }
                ),
            )
        after = connection.execute(
            "SELECT * FROM gold.economic_rate_history_capture WHERE slot=1"
        ).fetchone()
        assert before == after
        connection.rollback()
