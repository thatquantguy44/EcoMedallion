"""Benchmark comparisons must distinguish parity, timing gates and sample limits."""

import json
import subprocess

import pytest

pytest.importorskip("psycopg")
from scripts import benchmark_postgres_gold as bench  # noqa: E402


def test_revision_labels_resolve_to_immutable_source_commits():
    expected = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    assert bench.resolve_revision("HEAD") == expected
    assert bench.resolve_revision(expected[:8]) == expected


def samples(candidate=50, full=100):
    return [
        {
            label: {
                "worker_peak_rss_bytes": 1000,
                "workloads": {
                    name: {
                        "seconds": 100
                        if label == "baseline"
                        else (full if name == "full" else candidate),
                        "outputs": {"table": {"rows": 1, "sha256": "a" * 64}},
                    }
                    for name in ("upgrade", "unchanged", "append", "revision", "full")
                },
            }
            for label in ("baseline", "candidate")
        }
        for _ in range(3)
    ]


def test_gate_requires_complete_equal_outputs_and_repeated_target_improvement():
    result = bench.summarize_samples(samples())
    assert result["targets_passed"]
    assert result["routine_reduction_percent"]["append"] == 50
    assert result["full_regression_percent"] == 0
    assert not bench.summarize_samples(samples(candidate=60))["targets_passed"]
    assert not bench.summarize_samples(samples(full=120))["targets_passed"]
    assert not bench.summarize_samples(samples()[:1])["targets_passed"]


def test_revision_attribution_uses_only_non_overlapping_gold_children():
    profile = {
        "span_samples_truncated": False,
        "spans": [
            {
                "event": "span_finished",
                "name": "gold",
                "span_id": "gold",
                "parent_span_id": None,
                "duration_seconds": 10.0,
                "attributes": {},
            },
            {
                "event": "span_finished",
                "name": "gold.core_features",
                "span_id": "core",
                "parent_span_id": "gold",
                "duration_seconds": 2.0,
                "attributes": {},
            },
            {
                "event": "span_finished",
                "name": "warehouse.write",
                "span_id": "core-write",
                "parent_span_id": "core",
                "duration_seconds": 1.0,
                "attributes": {
                    "table": "gold_fred_feature_transforms",
                    "rows_written": 3,
                },
            },
            {
                "event": "span_finished",
                "name": "gold.calendar_validation",
                "span_id": "calendar",
                "parent_span_id": "gold",
                "duration_seconds": 1.0,
                "attributes": {},
            },
            {
                "event": "span_finished",
                "name": "gold.compute_parallel_total",
                "span_id": "terminal-compute",
                "parent_span_id": "gold",
                "duration_seconds": 3.0,
                "attributes": {},
            },
            {
                "event": "span_finished",
                "name": "warehouse.write",
                "span_id": "terminal-write",
                "parent_span_id": "gold",
                "duration_seconds": 1.5,
                "attributes": {
                    "table": "gold_treasury_curve_rolling",
                    "rows_written": 12,
                },
            },
            {
                "event": "span_finished",
                "name": "gold.series_correlation_incremental",
                "span_id": "downstream",
                "parent_span_id": "gold",
                "duration_seconds": 0.4,
                "attributes": {},
            },
            {
                "event": "span_finished",
                "name": "gold.sql_delete",
                "span_id": "delete",
                "parent_span_id": "gold",
                "duration_seconds": 0.5,
                "attributes": {},
            },
            {
                "event": "span_finished",
                "name": "gold.sql_select",
                "span_id": "read",
                "parent_span_id": "gold",
                "duration_seconds": 0.25,
                "attributes": {},
            },
            {
                "event": "span_finished",
                "name": "warehouse.commit",
                "span_id": "commit",
                "parent_span_id": "gold",
                "duration_seconds": 0.1,
                "attributes": {},
            },
        ],
    }

    result = bench.revision_attribution(profile)

    assert result["wall_seconds"] == 10.0
    assert result["accounted_seconds"] == 8.75
    assert result["unattributed_seconds"] == 1.25
    assert result["phases"] == {
        "core_refresh": 2.0,
        "calendar": 1.0,
        "terminal_compute": 3.0,
        "terminal_writes": 1.5,
        "terminal_deletes": 0.5,
        "terminal_reads": 0.25,
        "downstream_refresh": 0.4,
        "commit": 0.1,
    }
    assert result["direct_writes"] == [
        {
            "table": "gold_treasury_curve_rolling",
            "seconds": 1.5,
            "rows_written": 12,
        }
    ]


def test_revision_attribution_rejects_truncated_or_overlapping_profiles():
    profile = {
        "span_samples_truncated": True,
        "spans": [],
    }
    with pytest.raises(ValueError, match="truncated"):
        bench.revision_attribution(profile)

    profile = {
        "span_samples_truncated": False,
        "spans": [
            {
                "event": "span_finished",
                "name": "gold",
                "span_id": "gold",
                "parent_span_id": None,
                "duration_seconds": 1.0,
                "attributes": {},
            },
            {
                "event": "span_finished",
                "name": "gold.core_features",
                "span_id": "core",
                "parent_span_id": "gold",
                "duration_seconds": 2.0,
                "attributes": {},
            },
        ],
    }
    with pytest.raises(ValueError, match="overlap"):
        bench.revision_attribution(profile)


@pytest.mark.parametrize("kind", ["missing", "mismatch", "negative", "nonfinite"])
def test_gate_never_accepts_partial_or_invalid_comparisons(kind):
    data = samples()
    if kind == "missing":
        del data[0]["candidate"]["workloads"]["revision"]
    elif kind == "mismatch":
        data[0]["candidate"]["workloads"]["full"]["outputs"] = {}
    elif kind == "negative":
        data[0]["baseline"]["workloads"]["append"]["seconds"] = -1
    else:
        data[0]["candidate"]["workloads"]["full"]["seconds"] = float("nan")
    with pytest.raises(ValueError):
        bench.summarize_samples(data)


def test_cohort_is_explicit_unique_and_keeps_the_mutation_anchor(tmp_path):
    path = tmp_path / "cohort.json"
    path.write_text(json.dumps(["DGS10", "SPY:close", "RSP:close"]))
    assert bench.load_cohort(path) == ["DGS10", "SPY:close", "RSP:close"]
    assert bench.load_cohort(None) == bench.SERIES
    for bad in (
        [],
        ["DGS10", "DGS10"],
        ["UNRATE"],
        ["DGS10", None],
        ["DGS10", "bad\nvalue"],
    ):
        path.write_text(json.dumps(bad))
        with pytest.raises(ValueError):
            bench.load_cohort(path)


def test_separate_target_uses_environment_only_and_rejects_missing_settings(
    monkeypatch,
):
    monkeypatch.setenv("TEST_GOLD_TARGET", "protected-target-connection")
    assert bench.target_dsn("source", None) == "source"
    assert (
        bench.target_dsn("source", "TEST_GOLD_TARGET") == "protected-target-connection"
    )
    for name in ("MISSING_GOLD_TARGET", "../bad"):
        with pytest.raises(ValueError):
            bench.target_dsn("source", name)
