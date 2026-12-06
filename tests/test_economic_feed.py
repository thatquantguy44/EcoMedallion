"""Spec022: actual-observation and availability safety for economic solves."""

from datetime import date, datetime, timezone

import pytest

from fred_pipeline.economic_feed import (
    EconomicFeedError,
    build_economic_snapshot,
    load_catalog,
)

NOW = datetime(2026, 12, 4, 15, tzinfo=timezone.utc)


def records():
    return [
        {
            "source": "fred",
            "series_id": sid,
            "observation_date": "2026-12-03",
            "value": 4.0,
            "is_missing": 0,
            "realtime_start": "2026-12-04",
            "ingested_at": "2026-12-04T14:00:00+00:00",
        }
        for sid in load_catalog()
    ]


def build(rows):
    return build_economic_snapshot(
        rows, as_of=date(2026, 12, 4), published_at=NOW, run_id="trial-run"
    )


def test_AC_001_catalog_preserves_all_quote_roles():
    catalog = load_catalog()
    assert len(catalog) == 13
    assert catalog["SOFR"] == catalog["OBFR"] == "act_360"
    assert catalog["BAMLC0A4CBBB"] == catalog["T10Y2Y"] == "spread_pct"
    assert catalog["DCPF3M"] == catalog["DTB3"] == "discount_pct"


def test_AC_001_required_manifests_exist_and_are_unique_active_fred_series():
    from fred_pipeline.manifest import all_series, load_manifests

    catalog = load_catalog()
    specs = [
        s
        for s in all_series(load_manifests("manifests"), active_only=True)
        if s.series_id in catalog
    ]
    assert len(specs) == len(catalog)
    assert {s.series_id for s in specs} == set(catalog)
    assert all(s.source == "fred" and s.units == "Percent" for s in specs)


def test_AC_002_actual_common_date_and_availability_are_preserved():
    rows = records()
    rows.append({**rows[0], "observation_date": "2026-12-04", "value": 9.0})
    result = build(rows)
    assert len(result) == 13
    assert {r["observation_date"] for r in result} == {"2026-12-03"}
    assert {r["as_of_date"] for r in result} == {"2026-12-04"}
    assert {r["value_pct"] for r in result} == {4.0}
    assert {r["available_at"] for r in result} == {"2026-12-04T14:00:00+00:00"}
    assert len({r["snapshot_hash"] for r in result}) == 1
    assert result == build(list(reversed(rows)))


@pytest.mark.parametrize(
    "change",
    [
        {"observation_date": "2026-12-01"},
        {"observation_date": "2026-12-05"},
        {"observation_date": None},
        {"value": float("inf")},
        {"value": True},
        {"ingested_at": None},
        {"ingested_at": "2026-12-04T14:00:00"},
        {"ingested_at": "2026-12-04T16:00:00+00:00"},
        {"ingested_at": "2026-12-02T16:00:00+00:00"},
        {"realtime_start": "2026-12-05"},
        {"source": "unreviewed"},
    ],
)
def test_AC_002_invalid_source_input_refuses(change):
    rows = records()
    rows[0] = {**rows[0], **change}
    with pytest.raises(EconomicFeedError):
        build(rows)


def test_AC_002_missing_series_and_ambiguous_latest_refuse():
    with pytest.raises(EconomicFeedError):
        build(records()[:-1])
    rows = records()
    with pytest.raises(EconomicFeedError):
        build(rows + [{**rows[0], "value": 5.0}])


def test_AC_002_latest_revision_wins_without_changing_quote_basis():
    rows = records()
    older = {**rows[0], "realtime_start": "2026-12-03", "value": 2.0}
    result = build(rows + [older])
    assert {r["value_pct"] for r in result} == {4.0}
    discount = next(r for r in result if r["series_id"] == "DTB3")
    assert discount["value_pct"] == discount["quoted_rate_pct"] == 4.0
    assert discount["rate_basis"] == "discount_pct"


def test_AC_002_missing_values_do_not_create_a_common_date():
    rows = records()
    rows[0] = {**rows[0], "is_missing": 1, "value": None}
    with pytest.raises(EconomicFeedError):
        build(rows)


def test_AC_002_newer_withdrawn_revision_cannot_resurrect_an_old_value():
    rows = records()
    older = {**rows[0], "realtime_start": "2026-12-03"}
    withdrawn = {**rows[0], "value": None, "is_missing": 1}
    with pytest.raises(EconomicFeedError):
        build(rows[1:] + [older, withdrawn])


def test_AC_002_revision_cannot_precede_its_ingestion():
    rows = records()
    rows[0] = {**rows[0], "ingested_at": "2026-12-03T14:00:00+00:00"}
    with pytest.raises(EconomicFeedError):
        build(rows)


def test_AC_002_build_date_is_actual_utc_date_not_selection_cutoff():
    from datetime import timedelta

    result = build_economic_snapshot(
        records(),
        as_of=date(2026, 12, 4),
        published_at=NOW + timedelta(days=1),
        run_id="trial-run",
    )
    assert {row["as_of_date"] for row in result} == {"2026-12-05"}
    assert {row["selection_cutoff_date"] for row in result} == {"2026-12-04"}


def test_AC_003_partial_cohort_retains_accepted_publication(monkeypatch):
    from types import SimpleNamespace
    import fred_pipeline.economic_feed as feed
    import fred_pipeline.pipeline as pipeline_module

    publication = {"value": "previous-accepted"}

    class FailedPipeline:
        def __init__(self, *args, **kwargs):
            pass

        def run(self, *args, **kwargs):
            return SimpleNamespace(series_failed=1, series_succeeded=12)

    warehouse = SimpleNamespace(sync_meta=lambda manifests: None)
    monkeypatch.setattr(pipeline_module, "FredPipeline", FailedPipeline)
    monkeypatch.setattr(
        feed,
        "_publish_economic_snapshot",
        lambda *args: publication.update(value="changed"),
    )
    with pytest.raises(EconomicFeedError, match="did not succeed completely"):
        feed._refresh_cohort(
            SimpleNamespace(),
            warehouse,
            manifest_path="manifests",
            as_of=date(2026, 12, 4),
        )
    assert publication == {"value": "previous-accepted"}


def test_AC_003_missing_final_audit_retains_publication(monkeypatch):
    from types import SimpleNamespace
    import fred_pipeline.economic_feed as feed
    import fred_pipeline.pipeline as pipeline_module

    class UnauditedPipeline:
        _audit_persisted = False

        def __init__(self, *args, **kwargs):
            pass

        def run(self, *args, **kwargs):
            return SimpleNamespace(series_failed=0, series_succeeded=13)

    monkeypatch.setattr(pipeline_module, "FredPipeline", UnauditedPipeline)
    with pytest.raises(EconomicFeedError, match="audit was not persisted"):
        feed._refresh_cohort(
            SimpleNamespace(),
            SimpleNamespace(sync_meta=lambda manifests: None),
            manifest_path="manifests",
            as_of=date(2026, 12, 4),
        )


def test_AC_003_safe_pipeline_audit_and_logs_exclude_raw_errors(
    tmp_path, observations_payload, fake_client_cls, caplog, monkeypatch
):
    from fred_pipeline.config import PipelineConfig
    from fred_pipeline.fred_client import FredAPIError
    from fred_pipeline.local_store import LocalWarehouse
    from fred_pipeline.manifest import SeriesSpec
    from fred_pipeline.pipeline import FredPipeline
    import fred_pipeline.governance.email_network as email_network

    def forbidden(*args, **kwargs):
        raise AssertionError("notification preflight must not run")

    monkeypatch.setattr(email_network, "plan_alert_smtp", forbidden)
    marker = "ECONOMIC_FAKE_SECRET"
    client = fake_client_cls(
        {"SOFR": observations_payload},
        errors={"SOFR": FredAPIError("https://source.invalid/?api_key=" + marker)},
    )
    warehouse = LocalWarehouse(
        PipelineConfig(fred_api_key="test", notify_on="never"),
        db_path=str(tmp_path / "safe-errors.db"),
    )
    pipeline = FredPipeline(
        PipelineConfig(fred_api_key="test", notify_on="never"),
        client=client,
        warehouse=warehouse,
        safe_errors=True,
        plan_notifications=False,
    )
    pipeline._defer_run_alerts = True
    try:
        run = pipeline.run(
            [SeriesSpec(series_id="SOFR", title="SOFR", frequency="d")],
            build_gold_layer=False,
        )
        stored = warehouse.query("SELECT error_message FROM audit_etl_series_run")
        assert run.series_failed == 1
        assert stored and all(marker not in row["error_message"] for row in stored)
        assert marker not in caplog.text
        assert pipeline._audit_persisted
    finally:
        warehouse.close()


def test_AC_003_safe_factory_uses_safe_client_without_provided_route_bypass():
    from fred_pipeline.config import PipelineConfig
    from fred_pipeline.pipeline import FredPipeline
    from fred_pipeline.economic_feed_client import EconomicFeedFredClient

    pipeline = FredPipeline(
        PipelineConfig(fred_api_key="test"), safe_errors=True, plan_notifications=False
    )
    assert isinstance(pipeline.client, EconomicFeedFredClient)
    assert "fred" not in pipeline._provided_sources


def test_AC_003_refresh_does_not_commit_an_ambient_transaction():
    from types import SimpleNamespace

    pytest.importorskip("psycopg")
    from psycopg.pq import TransactionStatus
    from fred_pipeline.economic_feed import _economic_writer_scope

    connection = SimpleNamespace(
        info=SimpleNamespace(transaction_status=TransactionStatus.INTRANS)
    )
    with pytest.raises(EconomicFeedError, match="idle database"):
        with _economic_writer_scope(connection):
            pytest.fail("ambient transaction was accepted")


def test_AC_003_incremental_audit_error_does_not_leak_in_scoped_logs(caplog):
    from types import SimpleNamespace
    from fred_pipeline.config import PipelineConfig
    from fred_pipeline.pipeline import FredPipeline

    marker = "ECONOMIC_FAKE_DATABASE_SECRET"

    def fail(*args):
        raise RuntimeError(marker)

    warehouse = SimpleNamespace(
        supports_incremental_audit=True, persist_run_state=fail, persist_series_run=fail
    )
    pipeline = FredPipeline(
        PipelineConfig(),
        warehouse=warehouse,
        safe_errors=True,
        plan_notifications=False,
    )
    pipeline._persist_incremental_audit(
        SimpleNamespace(run_id="trial"), SimpleNamespace(series_id="SOFR")
    )
    assert "Failed to persist incremental audit" in caplog.text
    assert marker not in caplog.text


@pytest.mark.parametrize("changed", ["observation", "build", "capture", "conflict"])
def test_AC_003_older_or_conflicting_publication_retains_accepted_state(changed):
    from contextlib import nullcontext
    from datetime import timedelta
    from types import SimpleNamespace

    pytest.importorskip("psycopg")
    from psycopg.pq import TransactionStatus
    from fred_pipeline.economic_feed import _publish_economic_snapshot

    candidate = build(records())
    watermark = {
        "observed": date(2026, 12, 3),
        "built": date(2026, 12, 4),
        "captured": NOW - timedelta(seconds=1),
        "digest": "f" * 64,
    }
    if changed == "observation":
        watermark["observed"] = date(2026, 12, 4)
    elif changed == "build":
        watermark["built"] = date(2026, 12, 5)
    elif changed == "capture":
        watermark["captured"] = NOW + timedelta(seconds=1)
    else:
        watermark["captured"] = NOW

    class Store:
        info = SimpleNamespace(transaction_status=TransactionStatus.IDLE)
        accepted = "previous-accepted"

        def transaction(self):
            return nullcontext()

        def execute(self, statement):
            if statement == "DELETE FROM gold.economic_rate_snapshot":
                self.accepted = "deleted"
            return SimpleNamespace(fetchone=lambda: watermark)

    store = Store()
    with pytest.raises(EconomicFeedError, match="older than"):
        _publish_economic_snapshot(store, candidate)
    assert store.accepted == "previous-accepted"


def test_AC_003_live_publication_failure_rolls_back_existing_snapshot():
    """Opt-in only: rollback an injected failure against an accepted thirteen-row feed."""
    import os

    dsn = os.environ.get("ECONOMIC_FEED_TEST_DSN")
    if not dsn:
        pytest.skip("explicit ECONOMIC_FEED_TEST_DSN required")
    psycopg = pytest.importorskip("psycopg")
    from psycopg.rows import dict_row
    from fred_pipeline.economic_feed import _publish_economic_snapshot

    with psycopg.connect(dsn, row_factory=dict_row) as connection:
        before = connection.execute(
            "SELECT * FROM gold.economic_rate_snapshot ORDER BY series_id"
        ).fetchall()
        assert len(before) == 13
        connection.commit()

        class FailAfterDelete:
            info = connection.info
            transaction = connection.transaction

            def execute(self, statement):
                result = connection.execute(statement)
                if statement == "DELETE FROM gold.economic_rate_snapshot":
                    raise RuntimeError("injected publication failure")
                return result

        with pytest.raises(RuntimeError, match="injected publication failure"):
            _publish_economic_snapshot(FailAfterDelete(), before)
        after = connection.execute(
            "SELECT * FROM gold.economic_rate_snapshot ORDER BY series_id"
        ).fetchall()
        assert after == before
