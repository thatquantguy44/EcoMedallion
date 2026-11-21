"""Rolling consumers retain exact arithmetic without duplicate row lists."""

from datetime import date, timedelta
import hashlib
import json
import tracemalloc

import pytest

from fred_pipeline.writer import terminal_views as terminal


def history(n):
    return [
        (date(2024, 1, 1) + timedelta(days=i), float((i % 11) - 5) / 7)
        for i in range(n)
    ]


def test_rolling_iterator_matches_frozen_legacy_output():
    rows = list(
        terminal._iter_rolling_window_rows(history(301), (1, 5, 21, 63, 126, 252))
    )
    assert len(rows) == 1338
    assert (
        hashlib.sha256(
            json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()
        == "8e486837aa47e621e01758373303c05edd45d4f69b9bdb8aba32d0aed11bdb27"
    )
    assert terminal._rolling_window_rows(history(301), (1, 5, 21, 63, 126, 252)) == rows


@pytest.mark.parametrize(
    "name",
    [
        "compute_curve_spread_rolling",
        "compute_credit_spread_rolling",
        "compute_treasury_curve_rolling",
    ],
)
def test_rolling_consumers_do_not_materialize_helper_rows(monkeypatch, name):
    def forbidden(*args, **kwargs):
        raise AssertionError("consumer must not build an intermediate rolling-row list")

    monkeypatch.setattr(terminal, "_rolling_window_rows", forbidden)
    rows = [
        {"series_id": sid, "observation_date": day.isoformat(), "value": value}
        for sid in ("DGS10", "DGS2", "BAMLH0A0HYM2")
        for day, value in history(30)
    ]
    assert getattr(terminal, name)(rows, windows=(1, 5))


def test_rolling_iterator_has_no_output_sized_allocation():
    rows = history(20000)
    tracemalloc.start()
    try:
        count = sum(1 for _ in terminal._iter_rolling_window_rows(rows))
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert count > 100000
    assert peak < 8 * 1024**2, "rolling output dictionaries must not accumulate"


def test_terminal_results_are_released_before_raw_equity_reads(tmp_path, monkeypatch):
    import gc
    import weakref
    from fred_pipeline.config import PipelineConfig
    from fred_pipeline.io import local_store
    from tests.test_gold_core_incremental import seed_rows

    class ResultRows(list):
        pass

    refs = {}
    compute = local_store._compute_parallel

    def observe(tasks):
        results = compute(tasks)
        for name, result in results.items():
            if isinstance(result, list):
                results[name] = ResultRows(result)
                refs[name] = weakref.ref(results[name])
            elif isinstance(result, dict):
                for key, value in result.items():
                    if isinstance(value, list):
                        result[key] = ResultRows(value)
                        refs[name + "/" + key] = weakref.ref(result[key])
        return results

    wh = local_store.LocalWarehouse(
        PipelineConfig(), db_path=str(tmp_path / "lifetimes.db")
    )
    try:
        wh.merge_silver(seed_rows())
        read = wh._read_gold_silver_subset
        observed = []

        def guard(**kwargs):
            if refs and set(kwargs.get("sources", ())) & {"tiingo", "stooq", "ishares"}:
                gc.collect()
                alive = [
                    key
                    for key, ref in refs.items()
                    if ref() is not None and key != "macro_regime_daily"
                ]
                assert not alive, (
                    "Consumed terminal results retained during raw equity reads: "
                    + ",".join(alive)
                )
                observed.append(True)
            return read(**kwargs)

        monkeypatch.setattr(local_store, "_compute_parallel", observe)
        monkeypatch.setattr(wh, "_read_gold_silver_subset", guard)
        wh.build_gold(full=True)
        assert observed
    finally:
        wh.close()
