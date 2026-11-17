"""The optional Gold accelerator must not block the SQLite reference path."""

import builtins
import logging

import pytest

from fred_pipeline.io import local_store


@pytest.mark.parametrize(
    "error", [ImportError("DLL load failed"), OSError("missing DLL")]
)
def test_auto_engine_falls_back_on_native_import_failure(monkeypatch, caplog, error):
    monkeypatch.setenv("FRED_GOLD_ENGINE", "auto")
    original_import = builtins.__import__

    def failing_import(name, *args, **kwargs):
        if name == "fred_pipeline.gold_polars":
            raise error
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", failing_import)
    with caplog.at_level(logging.WARNING):
        mode, daily, *_ = local_store._gold_feature_impls()

    assert mode == "python"
    assert daily([]) == []
    assert "using pure-Python Gold computations" in caplog.text
    assert str(error) in caplog.text


def test_python_engine_does_not_import_polars(monkeypatch):
    monkeypatch.setenv("FRED_GOLD_ENGINE", "python")
    original_import = builtins.__import__

    def guarded_import(name, *args, **kwargs):
        if name == "fred_pipeline.gold_polars":
            raise AssertionError("Polars import was attempted")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", guarded_import)
    assert local_store._gold_feature_impls()[0] == "python"


def test_required_polars_engine_reports_import_failure(monkeypatch):
    monkeypatch.setenv("FRED_GOLD_ENGINE", "polars")
    original_import = builtins.__import__

    def failing_import(name, *args, **kwargs):
        if name == "fred_pipeline.gold_polars":
            raise OSError("missing DLL")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", failing_import)
    with pytest.raises(RuntimeError, match="requires a working Polars installation"):
        local_store._gold_feature_impls()


def test_invalid_gold_engine_is_rejected(monkeypatch):
    monkeypatch.setenv("FRED_GOLD_ENGINE", "unknown")
    with pytest.raises(ValueError, match="FRED_GOLD_ENGINE"):
        local_store._gold_feature_impls()
