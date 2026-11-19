"""Performance work must remain explainable and preserve Gold semantics."""

from types import SimpleNamespace

import pytest

from fred_pipeline.io.gold_core import plan_refresh
from fred_pipeline.performance import PerformanceCollector
from tests.test_gold_core_incremental import warehouse  # noqa: F401


@pytest.mark.parametrize(
    "forced,checkpoint,touched,expected",
    [
        (True, {}, {}, "forced_full"),
        (False, {}, {}, "missing_checkpoint"),
        (False, {"config_hash": "old"}, {}, "configuration_changed"),
        (False, "missing_tail", {}, "missing_daily_tail"),
        (False, "valid", {"X": "2024-01-01"}, "incremental"),
        (False, "valid", {}, "unchanged"),
    ],
)
def test_core_refresh_explains_why_it_rebuilds(
    tmp_path, forced, checkpoint, touched, expected
):
    import hashlib
    import json
    from fred_pipeline.writer.zscore_views import ZSCORE_WINDOWS

    if isinstance(checkpoint, str):
        checkpoint = {
            "config_hash": hashlib.sha256(
                json.dumps(
                    {"version": 2, "mode": "python", "windows": ZSCORE_WINDOWS},
                    sort_keys=True,
                ).encode()
            ).hexdigest(),
            "state": {"daily_tail": {}} if checkpoint == "valid" else {},
        }
    wh = SimpleNamespace(
        _get_build_watermark=lambda: "old",
        _touched_series_since_watermark=lambda _: (touched, "new"),
        _load_checkpoints=lambda _: {"core": checkpoint} if checkpoint else {},
    )
    collector = PerformanceCollector(output_dir=tmp_path)
    with collector.activate():
        plan = plan_refresh(wh, full=forced, mode="python")
    record = next(
        s
        for s in collector.finish()["spans"]
        if s["name"] == "gold.core_change_detection"
    )
    assert plan.reason == expected
    assert record["attributes"]["reason"] == expected
    assert plan.full == (expected not in {"incremental", "unchanged"})


def test_resume_diagnostics_distinguish_append_and_revision(warehouse, tmp_path):  # noqa: F811
    from tests.test_gold_core_incremental import silver_row

    warehouse.build_gold()
    for day, stamp, expected in (
        ("2024-05-12", "2024-09-01", "append"),
        ("2024-01-04", "2024-10-01", "historical_revision"),
    ):
        warehouse.merge_silver([silver_row("INDPRO", day, 42.0, stamp=stamp)])
        collector = PerformanceCollector(output_dir=tmp_path)
        with collector.activate():
            warehouse.build_gold()
        selections = [
            s
            for s in collector.finish()["spans"]
            if s["name"] == "gold.core_resume_plan"
        ]
        assert any(
            s["attributes"] == {"reason": expected, "series_count": 1}
            for s in selections
        )


def test_default_core_batch_bounds_live_series_and_preserves_reference(
    warehouse,  # noqa: F811
    monkeypatch,
):
    from fred_pipeline.io import local_store
    from tests.test_gold_core_incremental import silver_row, snapshot

    warehouse.merge_silver(
        [
            silver_row(f"BATCH{i:02d}", f"2024-01-{day:02d}", float(i + day))
            for i in range(17)
            for day in range(1, 5)
        ]
    )
    implementations = local_store._gold_feature_impls
    live_series = []

    def instrumented():
        mode, daily, transforms, *rest = implementations()

        def observe(builder):
            def build(rows, *args, **kwargs):
                live_series.append(len({r["series_id"] for r in rows}))
                return builder(rows, *args, **kwargs)

            return build

        return mode, observe(daily), observe(transforms), *rest

    monkeypatch.setattr(local_store, "_gold_feature_impls", instrumented)
    monkeypatch.delenv("FRED_GOLD_SERIES_BATCH_SIZE", raising=False)
    warehouse.build_gold(full=True)
    assert live_series and max(live_series) <= 16
    candidate = snapshot(warehouse)
    live_series.clear()
    monkeypatch.setenv("FRED_GOLD_SERIES_BATCH_SIZE", "32")
    warehouse.build_gold(full=True)
    assert max(live_series) > 16
    assert snapshot(warehouse) == candidate
