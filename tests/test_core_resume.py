"""Appending must preserve each compute mode's full-history arithmetic."""

from datetime import date, timedelta
import json
import math
import random

import pytest

from fred_pipeline.writer.features import compute_feature_transforms
from fred_pipeline.writer.zscore_views import compute_zscore_tables


def rows(values):
    return [
        {
            "series_id": "X",
            "observation_date": (date(2000, 1, 1) + timedelta(days=i * 3)).isoformat(),
            "value": v,
            "is_missing": v is None,
        }
        for i, v in enumerate(values)
    ]


def features(raw, mode):
    if mode == "python":
        return compute_feature_transforms(raw)
    pytest.importorskip("polars")
    from fred_pipeline.writer.gold_polars import compute_feature_transforms_frame

    return compute_feature_transforms_frame(raw).to_dicts()


def canonical(items):
    def value(v):
        return "NaN" if isinstance(v, float) and math.isnan(v) else v

    return sorted(
        [tuple((k, value(v)) for k, v in sorted(row.items())) for row in items],
        key=repr,
    )


@pytest.mark.parametrize("mode", ["python", "polars"])
@pytest.mark.parametrize("split", [0, 1, 12, 120, 200])
def test_resume_matches_full_at_arbitrary_splits(mode, split):
    from fred_pipeline.writer.core_incremental import seed_state, resume_series

    rng = random.Random(18)
    raw = rows([float(rng.randrange(21)) for _ in range(240)])
    state = json.loads(json.dumps(seed_state(raw[:split], mode)))
    transforms, rolling, heatmap, state = resume_series(
        raw[split:],
        state,
        mode,
        lambda value: sum(r["value"] <= value for r in raw[:split]),
    )
    expected = features(raw, mode)
    full_rolling, full_heatmap = compute_zscore_tables(expected)
    frontier = raw[split]["observation_date"]
    for actual, full in (
        (transforms, expected),
        (rolling, full_rolling),
        (heatmap, full_heatmap),
    ):
        assert canonical(actual) == canonical(
            [r for r in full if r["observation_date"] >= frontier]
        )
    assert state["n"] == len(raw)
    assert len(state["lookback"]) <= 410


@pytest.mark.parametrize("mode", ["python", "polars"])
def test_multiple_resumes_and_missing_append(mode):
    from fred_pipeline.writer.core_incremental import seed_state, resume_series

    raw = rows([float(i % 17) for i in range(260)])
    raw[210]["value"] = None
    raw[210]["is_missing"] = True
    state = seed_state(raw[:200], mode)
    actual = [[], [], []]
    for start, end in ((200, 210), (210, 211), (211, 260)):
        prefix = [r["value"] for r in raw[:start] if not r["is_missing"]]
        result = resume_series(
            raw[start:end],
            json.loads(json.dumps(state)),
            mode,
            lambda value: sum(v <= value for v in prefix),
        )
        for index in range(3):
            actual[index].extend(result[index])
        state = result[3]
        assert state["frontier"] == raw[end - 1]["observation_date"]
    expected = features(raw, mode)
    rolling, heatmap = compute_zscore_tables(expected)
    for values, full in zip(actual, (expected, rolling, heatmap)):
        assert canonical(values) == canonical(
            [r for r in full if r["observation_date"] >= raw[200]["observation_date"]]
        )


@pytest.mark.parametrize("mode", ["python", "polars"])
@pytest.mark.parametrize("kind", ["large", "fractional", "constant"])
def test_resume_preserves_fractional_and_cancellation_arithmetic(mode, kind):
    from fred_pipeline.writer.core_incremental import seed_state, resume_series

    values = (
        [1e8 + (i % 11) * 1e-4 for i in range(600)]
        if kind == "large"
        else [i * 0.13 + math.sin(i) for i in range(600)]
        if kind == "fractional"
        else [5.0] * 600
    )
    raw = rows(values)
    split = 400
    actual = resume_series(
        raw[split:],
        json.loads(json.dumps(seed_state(raw[:split], mode))),
        mode,
        lambda v: sum(x <= v for x in values[:split]),
    )
    expected = features(raw, mode)
    rolling, heatmap = compute_zscore_tables(expected)
    for result, full in zip(actual[:3], (expected, rolling, heatmap)):
        assert canonical(result) == canonical(
            [r for r in full if r["observation_date"] >= raw[split]["observation_date"]]
        )


@pytest.mark.parametrize("kind", ["revision", "bulk", "nonfinite"])
def test_unsupported_append_requests_reference_fallback(kind):
    from fred_pipeline.writer.core_incremental import (
        CannotResume,
        seed_state,
        resume_series,
    )

    raw = rows([1.0] * 300)
    state = seed_state(raw[:20], "python")
    suffix = raw[10:21] if kind == "revision" else raw[20:]
    if kind == "nonfinite":
        suffix = [{**raw[20], "value": float("inf")}]
    with pytest.raises(CannotResume):
        resume_series(suffix, state, "python", lambda value: 20)


@pytest.mark.parametrize("mode", ["python", "polars"])
def test_seed_state_avoids_full_history_accumulator_arrays(mode):
    import tracemalloc
    from fred_pipeline.writer.core_incremental import seed_state

    if mode == "polars":
        pytest.importorskip("polars")
    raw = rows([i * 0.13 for i in range(120_000)])
    seed_state(raw[:1], mode)  # Exclude optional-library import allocations.
    tracemalloc.start()
    try:
        state = seed_state(raw, mode)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert state["n"] == len(raw)
    assert len(state["prefix"]) == 120
    assert peak < 16 * 1024**2, f"Checkpoint seeding allocated {peak:,} bytes"
