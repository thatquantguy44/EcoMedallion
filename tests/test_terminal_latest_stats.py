"""Snapshot consumers only need the final strict percentile, not its history."""

import random

import pytest

from fred_pipeline import terminal_views
from fred_pipeline.catalog_config import CatalogEntry
from fred_pipeline.rates_complex_config import BenchmarkBoardConfig, BenchmarkRateDef


@pytest.mark.parametrize(
    "values",
    [
        [],
        [0.0],
        [1.0, 1.0],
        [2.0, 1.0, 2.0],
        [0.0, -1.0, 2.0, 0.0],
        [float("nan"), 1.0, 2.0],
        [1.0, float("nan")],
        [float("-inf"), 0.0, float("inf")],
        [5.0] * 300,
        [random.Random(i).randrange(21) for i in range(400)],
    ],
)
def test_final_percentile_matches_reference(values):
    expected = terminal_views._expanding_percentile(values)
    assert terminal_views._latest_percentile(values) == (
        expected[-1] if expected else None
    )


def test_final_rank_uses_a_linear_number_of_comparisons():
    comparisons = []

    class Tracked(float):
        def __lt__(self, other):
            comparisons.append(True)
            return super().__lt__(other)

    values = [Tracked(i % 17) for i in range(1000)]
    terminal_views._latest_percentile(values)
    assert len(comparisons) <= len(values)


def test_snapshot_engines_do_not_build_historical_percentiles(monkeypatch):
    rows = [
        dict(
            series_id="X",
            observation_date=f"2024-01-{i:02d}",
            value=float(i % 4),
            is_missing=False,
            realtime_start="2024-01-01",
            source="fred",
            ingested_at="2024-01-01T00:00:00+00:00",
        )
        for i in range(1, 20)
    ]
    catalog = [CatalogEntry(series_id="X", econ_category="LABOR")]
    board = BenchmarkBoardConfig(rates=(BenchmarkRateDef("X", "X", "policy"),))
    before_dashboard = terminal_views.compute_macro_dashboard(rows, catalog)
    before_board = terminal_views.compute_benchmark_rate_board(rows, board)

    def unexpected(*args, **kwargs):
        raise AssertionError(
            "snapshot engines must not calculate every historical rank"
        )

    monkeypatch.setattr(terminal_views, "_expanding_percentile", unexpected)
    assert terminal_views.compute_macro_dashboard(rows, catalog) == before_dashboard
    assert terminal_views.compute_benchmark_rate_board(rows, board) == before_board
