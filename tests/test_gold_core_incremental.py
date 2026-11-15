"""Core Gold must skip unchanged data and equal forced full rebuilds."""

from datetime import date, timedelta

import pytest

from fred_pipeline.config import Environment, PipelineConfig
from fred_pipeline.io.local_store import LocalWarehouse

CORE_TABLES = (
    "gold_fred_latest_observation",
    "gold_fred_revision_stats",
    "gold_fred_macro_feature_daily",
    "gold_fred_feature_transforms",
    "gold_fred_series_zscore_rolling",
    "gold_zscore_heatmap",
)


def silver_row(sid, day, value, *, stamp="2024-07-01", vintage=""):
    return {
        "source": "fred",
        "series_id": sid,
        "observation_date": day,
        "realtime_start": vintage,
        "realtime_end": "",
        "value": value,
        "raw_value": str(value),
        "is_missing": value is None,
        "row_hash": f"{sid}:{day}:{value}:{vintage}",
        "revision_number": 1,
        "ingested_at": stamp,
        "run_id": "test",
    }


def seed_rows():
    return [
        silver_row(
            sid,
            (date(2024, 1, 1) + timedelta(days=i)).isoformat(),
            float((i + offset) % 13),
        )
        for offset, sid in enumerate(("INDPRO", "UNRATE", "STABLE"))
        for i in range(130)
    ]


def snapshot(warehouse, tables=CORE_TABLES):
    return {
        table: sorted(
            warehouse.query(f"SELECT * FROM {table}"),
            key=lambda r: repr(sorted(r.items())),
        )
        for table in tables
    }


@pytest.fixture(params=["python", "polars"])
def warehouse(request, tmp_path, monkeypatch):
    if request.param == "python":
        from fred_pipeline.features import (
            compute_curve_spreads,
            compute_feature_transforms,
            compute_revision_stats,
        )
        from fred_pipeline.transform import daily_feature_matrix

        monkeypatch.setattr(
            "fred_pipeline.io.local_store._gold_feature_impls",
            lambda: (
                "python",
                daily_feature_matrix,
                compute_feature_transforms,
                compute_curve_spreads,
                compute_revision_stats,
            ),
        )
    else:
        pytest.importorskip("polars")
    wh = LocalWarehouse(
        PipelineConfig(environment=Environment.DEV, fred_api_key="k"),
        db_path=str(tmp_path / "core.db"),
    )
    wh.merge_silver(seed_rows())
    yield wh
    wh.close()


def test_unchanged_build_does_not_mutate_any_core_rows(warehouse, monkeypatch):
    warehouse.build_gold()
    before = snapshot(warehouse, CORE_TABLES + ("gold_ml_feature_matrix",))
    warehouse.conn.execute("CREATE TABLE core_mutations (table_name TEXT)")
    for table in CORE_TABLES:
        for event in ("INSERT", "DELETE", "UPDATE"):
            warehouse.conn.execute(
                f"CREATE TRIGGER track_{table}_{event} AFTER {event} ON {table} "
                f"BEGIN INSERT INTO core_mutations VALUES ('{table}'); END"
            )
    warehouse.conn.commit()

    def unexpected_compute(*args, **kwargs):
        raise AssertionError("unchanged observations must not recompute z-scores")

    monkeypatch.setattr(
        "fred_pipeline.io.gold_core.compute_zscore_tables", unexpected_compute
    )
    monkeypatch.setattr(warehouse, "_gold_latest_inventory", unexpected_compute)
    warehouse.build_gold()
    assert snapshot(warehouse, CORE_TABLES + ("gold_ml_feature_matrix",)) == before
    assert warehouse.query("SELECT * FROM core_mutations") == []


@pytest.mark.parametrize(
    "mutation", ["append", "revision", "missing", "new_series", "retreat"]
)
def test_incremental_core_equals_full_after_changes(warehouse, mutation):
    warehouse.build_gold()
    if mutation == "append":
        rows = [silver_row("INDPRO", "2024-05-12", 42.0, stamp="2024-08-01")]
    elif mutation == "revision":
        rows = [
            silver_row(
                "INDPRO", "2024-01-04", 99.0, stamp="2024-08-01", vintage="2024-08-01"
            )
        ]
    elif mutation == "missing":
        rows = [silver_row("INDPRO", "2024-01-04", None, stamp="2024-08-01")]
    elif mutation == "new_series":
        rows = [silver_row("NEW", "2024-01-05", 10.0, stamp="2024-08-01")]
    else:
        rows = [
            silver_row(sid, "2024-05-09", None, stamp="2024-08-01")
            for sid in ("INDPRO", "UNRATE", "STABLE")
        ]
    warehouse.merge_silver(rows)
    warehouse.build_gold()
    incremental = snapshot(warehouse, CORE_TABLES + ("gold_ml_feature_matrix",))
    warehouse.build_gold(full=True)
    assert snapshot(warehouse, CORE_TABLES + ("gold_ml_feature_matrix",)) == incremental


def test_failed_refresh_rolls_back_core_and_checkpoint_then_retries(
    warehouse, monkeypatch
):
    warehouse.build_gold()
    old = snapshot(warehouse)
    old_checkpoints = warehouse._load_checkpoints("gold_core_features")
    old_series = warehouse._load_checkpoints("gold_core_series")
    warehouse.merge_silver(
        [silver_row("INDPRO", "2024-05-10", 50.0, stamp="2024-08-01")]
    )
    original = warehouse._rebuild_ecb_fx_reference_rates
    monkeypatch.setattr(
        warehouse,
        "_rebuild_ecb_fx_reference_rates",
        lambda: (_ for _ in ()).throw(RuntimeError("injected")),
    )
    with pytest.raises(RuntimeError, match="injected"):
        warehouse.build_gold()
    assert snapshot(warehouse) == old
    assert warehouse._load_checkpoints("gold_core_features") == old_checkpoints
    assert warehouse._load_checkpoints("gold_core_series") == old_series
    monkeypatch.setattr(warehouse, "_rebuild_ecb_fx_reference_rates", original)
    warehouse.build_gold()
    incremental = snapshot(warehouse)
    warehouse.build_gold(full=True)
    assert snapshot(warehouse) == incremental


@pytest.mark.parametrize("invalidation", ["absent", "incompatible"])
def test_checkpoint_invalidation_rebuilds_existing_outputs(warehouse, invalidation):
    warehouse.build_gold()
    expected = snapshot(warehouse)
    warehouse.conn.execute("DELETE FROM gold_zscore_heatmap")
    if invalidation == "absent":
        warehouse._clear_checkpoints("gold_core_features")
    else:
        warehouse.conn.execute(
            "UPDATE gold_incremental_checkpoint SET config_hash='old' "
            "WHERE table_name='gold_core_features'"
        )
    warehouse.conn.commit()
    warehouse.build_gold()
    assert snapshot(warehouse) == expected


def test_forced_full_recovers_a_corrupt_core_checkpoint(warehouse):
    warehouse.build_gold()
    expected = snapshot(warehouse)
    warehouse.conn.execute(
        "UPDATE gold_incremental_checkpoint SET state_json='invalid json' "
        "WHERE table_name='gold_core_features'"
    )
    warehouse.conn.commit()
    warehouse.build_gold(full=True)
    assert snapshot(warehouse) == expected


def test_missing_append_then_valid_correction_uses_revision_path(
    warehouse, monkeypatch
):
    warehouse.build_gold()
    warehouse.merge_silver(
        [silver_row("INDPRO", "2024-05-12", None, stamp="2024-08-01")]
    )
    warehouse.build_gold()
    state = warehouse._load_checkpoints("gold_core_series")["INDPRO"]["state"]
    assert state["frontier"] == "2024-05-12"
    warehouse.merge_silver(
        [silver_row("INDPRO", "2024-05-12", 42.0, stamp="2024-09-01")]
    )

    def not_an_append(*args, **kwargs):
        raise AssertionError("a missing-to-valid correction is a revision")

    monkeypatch.setattr(
        "fred_pipeline.writer.core_incremental.resume_series", not_an_append
    )
    warehouse.build_gold()
    incremental = snapshot(warehouse)
    warehouse.build_gold(full=True)
    assert snapshot(warehouse) == incremental


@pytest.mark.parametrize("kind", ["append", "revision"])
def test_changed_suffix_preserves_old_physical_rows(warehouse, monkeypatch, kind):
    warehouse.build_gold()
    warehouse.conn.execute("CREATE TABLE prefix_mutations (day TEXT)")
    for table in CORE_TABLES:
        column = (
            "as_of_date"
            if table == "gold_fred_macro_feature_daily"
            else "observation_date"
        )
        warehouse.conn.execute(
            f"CREATE TRIGGER prefix_{table} AFTER DELETE ON {table} "
            f"WHEN OLD.series_id='INDPRO' BEGIN INSERT INTO prefix_mutations VALUES (OLD.{column}); END"
        )
    warehouse.conn.commit()
    day = "2024-05-12" if kind == "append" else "2024-03-15"
    warehouse.merge_silver([silver_row("INDPRO", day, 42.0, stamp="2024-08-01")])
    if kind == "append":

        def full_compute_is_not_an_append(*args, **kwargs):
            raise AssertionError("strict append must use saved state")

        monkeypatch.setattr(
            "fred_pipeline.io.gold_core.compute_zscore_tables",
            full_compute_is_not_an_append,
        )
    warehouse.build_gold()
    assert warehouse.query("SELECT * FROM prefix_mutations WHERE day < ?", (day,)) == []


def test_polars_defers_transform_dicts_until_after_dense_daily_frame(
    tmp_path, monkeypatch
):
    pl = pytest.importorskip("polars")
    from fred_pipeline.io import local_store

    mode, daily, transforms, spreads, revisions = local_store._gold_feature_impls()
    if mode != "polars":
        pytest.skip("Polars is optional")
    daily_finished = []
    converted = []
    original = pl.DataFrame.to_dicts

    def measured_daily(*args, **kwargs):
        frame = daily(*args, **kwargs)
        daily_finished.append(True)
        return frame

    def guarded_dicts(frame):
        if {"mom", "yoy", "zscore", "diff"}.issubset(frame.columns):
            assert daily_finished, (
                "do not retain Python transforms during the dense daily build"
            )
            converted.append(frame.height)
        return original(frame)

    monkeypatch.setattr(
        local_store,
        "_gold_feature_impls",
        lambda: (mode, measured_daily, transforms, spreads, revisions),
    )
    monkeypatch.setattr(pl.DataFrame, "to_dicts", guarded_dicts)
    wh = LocalWarehouse(
        PipelineConfig(environment=Environment.TEST, fred_api_key="k"),
        db_path=str(tmp_path / "deferred.db"),
    )
    try:
        wh.merge_silver(seed_rows())
        wh.build_gold()
        assert len(converted) == 3
        assert sum(converted) == 390
    finally:
        wh.close()
