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
