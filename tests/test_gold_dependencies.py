"""Skip contracts must include effective inputs and configuration."""

from dataclasses import replace
import pytest
from tests.test_postgres_warehouse import postgres_dsn  # noqa: F401
from tests.test_gold_core_incremental import silver_row, snapshot

from fred_pipeline.recession_model import load_recession_model_config


def recession_inputs():
    return dict(
        latest_rows=[
            {"series_id": "USREC", "observation_date": "2024-02-01", "value": 0.0}
        ],
        ns_factor_rows=[{"observation_date": "2024-01-01", "beta1": 1.0}],
        feature_transform_rows=[],
        credit_spread_rows=[],
        funding_stress_rows=[],
        regime_rows=[],
        cfg=load_recession_model_config(),
    )


@pytest.mark.parametrize(
    "field",
    [
        "min_obs",
        "l2_lambda",
        "max_iter",
        "tol",
        "horizon_months",
        "ns_slope",
        "unrate_mom",
        "indpro_mom",
        "hy_oas_zscore",
        "hy_oas_instrument",
        "funding_stress",
        "regime_composite",
    ],
)
def test_recession_key_covers_every_option(field):
    from fred_pipeline.recession_model import recession_input_key

    inputs = recession_inputs()
    key = recession_input_key(**inputs)
    old = getattr(inputs["cfg"], field)
    new = (
        not old
        if isinstance(old, bool)
        else old + "other"
        if isinstance(old, str)
        else (1, 2)
        if isinstance(old, tuple)
        else old + 1
    )
    inputs["cfg"] = replace(inputs["cfg"], **{field: new})
    assert recession_input_key(**inputs) != key


def test_recession_key_uses_effective_asof_values_and_labels():
    from fred_pipeline.recession_model import recession_input_key

    inputs = recession_inputs()
    key = recession_input_key(**inputs)
    inputs["ns_factor_rows"].append({"observation_date": "2024-03-01", "beta1": 2.0})
    assert recession_input_key(**inputs) == key
    inputs["ns_factor_rows"][0]["beta1"] = 0.0
    assert recession_input_key(**inputs) != key
    zero = recession_input_key(**inputs)
    inputs["ns_factor_rows"] = []
    assert recession_input_key(**inputs) != zero
    inputs["latest_rows"][0]["value"] = 1.0
    assert recession_input_key(**inputs) != key


def test_unchanged_recession_skips_irls_and_future_features(tmp_path, monkeypatch):
    from fred_pipeline.config import Environment, PipelineConfig
    from fred_pipeline.io.local_store import LocalWarehouse
    from tests.test_gold_core_incremental import silver_row, snapshot

    wh = LocalWarehouse(
        PipelineConfig(environment=Environment.TEST, fred_api_key="k"),
        db_path=str(tmp_path / "model.db"),
    )
    try:
        wh.merge_silver(
            [
                silver_row("USREC", "2024-02-01", 0.0),
                silver_row("UNRATE", "2024-01-01", 4.0),
            ]
        )
        wh.build_gold()
        expected = snapshot(wh, ("gold_recession_probability_daily",))

        def unexpected(*args, **kwargs):
            raise AssertionError("unchanged model must not train")

        with monkeypatch.context() as patch:
            patch.setattr(
                "fred_pipeline.recession_model.compute_recession_probability",
                unexpected,
            )
            wh.build_gold()
            wh.merge_silver(
                [silver_row("UNRATE", "2024-03-01", 5.0, stamp="2024-08-01")]
            )
            wh.build_gold()
            assert snapshot(wh, ("gold_recession_probability_daily",)) == expected
        wh.build_gold(full=True)
        assert snapshot(wh, ("gold_recession_probability_daily",)) == expected
    finally:
        wh.close()


CACHED_TABLES = (
    "gold_equity_return_daily",
    "gold_equity_price_reconciliation",
    "gold_realized_volatility",
    "gold_index_constituents",
    "gold_equity_total_return_index",
    "gold_equity_factor_attribution",
    "gold_equity_factor_implied_return",
    "gold_recession_probability_daily",
)


def source_row(source, sid, value, day="2024-01-02", stamp="2024-07-01"):
    return {**silver_row(sid, day, value, stamp=stamp), "source": source}


@pytest.fixture(params=["sqlite", "postgres"])
def dependency_warehouse(request, tmp_path):
    from fred_pipeline.config import PipelineConfig, Environment
    from fred_pipeline.io.local_store import LocalWarehouse
    from fred_pipeline.io.postgres_store import PostgresWarehouse

    cfg = PipelineConfig(environment=Environment.TEST, fred_api_key="k")
    wh = (
        LocalWarehouse(cfg, db_path=str(tmp_path / "dependencies.db"))
        if request.param == "sqlite"
        else PostgresWarehouse(cfg, dsn=request.getfixturevalue("postgres_dsn"))
    )
    wh.merge_silver(
        [
            source_row("tiingo", ticker + ":" + field, value, day)
            for ticker in ("SPY", "RSP")
            for day, value in [("2024-01-02", 100.0), ("2024-01-03", 101.0)]
            for field, value in [
                ("adjClose", value),
                ("close", value),
                ("divCash", 0.0),
                ("splitFactor", 1.0),
            ]
        ]
        + [
            source_row("stooq", "SPY:close", 100.0),
            source_row("ishares", "SPY:AAPL", 6.0),
            silver_row("USREC", "2024-02-01", 0.0),
            silver_row("UNRATE", "2024-01-01", 4.0),
        ]
    )
    wh.build_gold()
    yield wh
    wh.close()


def test_noop_avoids_equity_histories_and_model_compute(
    dependency_warehouse, monkeypatch
):
    wh = dependency_warehouse
    before = snapshot(wh, CACHED_TABLES)
    read = wh._read_gold_silver_subset

    def guard_raw(**kwargs):
        assert not set(kwargs.get("sources", ())) & {"stooq", "tiingo", "ishares"}
        return read(**kwargs)

    original = wh._read

    def guard_gold(table, *args, **kwargs):
        assert table != "gold_equity_return_daily"
        return original(table, *args, **kwargs)

    def unexpected(*args, **kwargs):
        raise AssertionError("unchanged dependency must skip compute")

    with monkeypatch.context() as patch:
        patch.setattr(wh, "_read_gold_silver_subset", guard_raw)
        patch.setattr(wh, "_read", guard_gold)
        for module, name in [
            ("equity_views", "compute_equity_return_daily"),
            ("equity_factor_attribution", "compute_equity_factor_attribution"),
            ("recession_model", "compute_recession_probability"),
        ]:
            patch.setattr("fred_pipeline." + module + "." + name, unexpected)
        wh.build_gold()
    assert snapshot(wh, CACHED_TABLES) == before
    wh.build_gold(full=True)
    assert snapshot(wh, CACHED_TABLES) == before


@pytest.mark.parametrize(
    "source,sid,expected",
    [
        ("tiingo", "SPY:divCash", {"tiingo"}),
        ("tiingo", "SPY:adjClose", {"stooq", "tiingo"}),
        ("ishares", "SPY:AAPL", {"ishares"}),
        ("stooq", "SPY:close", {"stooq", "tiingo"}),
        ("stooq", "SPY:volume", set()),
    ],
)
def test_equity_dependencies_read_only_their_inputs(
    dependency_warehouse, monkeypatch, source, sid, expected
):
    wh = dependency_warehouse
    reads = []
    read = wh._read_gold_silver_subset

    def capture(**kwargs):
        if set(kwargs.get("sources", ())) & {"stooq", "tiingo", "ishares"}:
            reads.append(kwargs)
        return read(**kwargs)

    wh.merge_silver([source_row(source, sid, 2.0, stamp="2024-08-01")])
    with monkeypatch.context() as patch:
        patch.setattr(wh, "_read_gold_silver_subset", capture)
        wh.build_gold()
    assert {s for call in reads for s in call["sources"]} == expected
    if sid.endswith(":divCash"):
        assert reads[0]["series_ids"] == ["SPY:close", "SPY:divCash", "SPY:splitFactor"]
    incremental = snapshot(wh, CACHED_TABLES)
    wh.build_gold(full=True)
    assert snapshot(wh, CACHED_TABLES) == incremental


def test_dependency_records_and_outputs_roll_back_together(
    dependency_warehouse, monkeypatch
):
    wh = dependency_warehouse
    before = snapshot(wh, CACHED_TABLES)
    old = wh._load_checkpoints("gold_dependencies")
    wh.merge_silver([source_row("tiingo", "SPY:adjClose", 120.0, stamp="2024-08-01")])

    def fail(*args, **kwargs):
        raise RuntimeError("late failure")

    with monkeypatch.context() as patch:
        patch.setattr(wh, "_set_build_watermark", fail)
        with pytest.raises(RuntimeError, match="late failure"):
            wh.build_gold()
    assert snapshot(wh, CACHED_TABLES) == before
    assert wh._load_checkpoints("gold_dependencies") == old
    wh.build_gold()
    incremental = snapshot(wh, CACHED_TABLES)
    wh.build_gold(full=True)
    assert snapshot(wh, CACHED_TABLES) == incremental


@pytest.mark.parametrize(
    "kind", ["label", "historical_feature", "config", "missing_output", "missing_state"]
)
def test_recession_invalidations_retrain(dependency_warehouse, monkeypatch, kind):
    from fred_pipeline import recession_model

    wh = dependency_warehouse
    calls = []
    compute = recession_model.compute_recession_probability

    def capture(*args, **kwargs):
        calls.append(True)
        return compute(*args, **kwargs)

    if kind == "label":
        wh.merge_silver([silver_row("USREC", "2024-02-01", 1.0, stamp="2024-08-01")])
    elif kind == "historical_feature":
        wh.merge_silver([silver_row("UNRATE", "2024-01-15", 5.0, stamp="2024-08-01")])
    elif kind == "missing_output":
        wh.conn.execute("DELETE FROM gold_recession_probability_daily")
        wh.conn.commit()
    elif kind == "missing_state":
        wh._clear_checkpoints("gold_dependencies")
        wh.conn.commit()
    with monkeypatch.context() as patch:
        if kind == "config":
            cfg = replace(recession_model.load_recession_model_config(), l2_lambda=0.5)
            patch.setattr(recession_model, "load_recession_model_config", lambda: cfg)
        patch.setattr(recession_model, "compute_recession_probability", capture)
        wh.build_gold()
        assert len(calls) == 1
        incremental = snapshot(wh, CACHED_TABLES)
        wh.build_gold(full=True)
        assert snapshot(wh, CACHED_TABLES) == incremental


@pytest.mark.parametrize(
    "kind", ["config_windows", "config_min_obs", "config_tickers", "pca"]
)
def test_factor_dependencies_invalidate_without_price_read(
    dependency_warehouse, monkeypatch, kind
):
    from fred_pipeline import equity_factor_attribution, macro_pca

    wh = dependency_warehouse
    calls = []
    compute = equity_factor_attribution.compute_equity_factor_attribution

    def capture(*args, **kwargs):
        calls.append(True)
        return compute(*args, **kwargs)

    read = wh._read_gold_silver_subset

    def guard_raw(**kwargs):
        assert not set(kwargs.get("sources", ())) & {"stooq", "tiingo", "ishares"}
        return read(**kwargs)

    with monkeypatch.context() as patch:
        if kind == "pca":
            patch.setattr(
                macro_pca,
                "compute_macro_factor_scores",
                lambda *args, **kwargs: dict(
                    scores=[
                        dict(
                            observation_date="2024-01-01",
                            factor=1,
                            score=2.0,
                            explained_variance_ratio=1.0,
                            cumulative_variance_ratio=1.0,
                            n_obs=1,
                        )
                    ],
                    loadings=[],
                ),
            )
        else:
            cfg = equity_factor_attribution.load_equity_factor_config()
            change = {"windows": (1, 2), "min_obs": 2, "tickers": ("SPY",)}
            field = kind.removeprefix("config_")
            cfg = replace(cfg, **{field: change[field]})
            patch.setattr(
                equity_factor_attribution, "load_equity_factor_config", lambda: cfg
            )
        patch.setattr(wh, "_read_gold_silver_subset", guard_raw)
        patch.setattr(
            equity_factor_attribution, "compute_equity_factor_attribution", capture
        )
        wh.build_gold()
        assert len(calls) == 1


def test_price_cache_includes_reconciliation_config(dependency_warehouse, monkeypatch):
    from fred_pipeline import equity_reconciliation_config

    wh = dependency_warehouse
    cfg = replace(
        equity_reconciliation_config.load_equity_reconciliation_config(),
        tolerance_pct=100.0,
    )
    old = wh._load_checkpoints("gold_dependencies")["prices"]
    with monkeypatch.context() as patch:
        patch.setattr(
            equity_reconciliation_config,
            "load_equity_reconciliation_config",
            lambda: cfg,
        )
        wh.build_gold()
        assert (
            wh._load_checkpoints("gold_dependencies")["prices"]["config_hash"]
            != old["config_hash"]
        )
        incremental = snapshot(wh, CACHED_TABLES)
        wh.build_gold(full=True)
        assert snapshot(wh, CACHED_TABLES) == incremental


@pytest.mark.parametrize(
    "table,row",
    [
        ("ns_factor_rows", dict(observation_date="2024-01-01", beta1=2.0)),
        (
            "feature_transform_rows",
            dict(series_id="UNRATE", observation_date="2024-01-01", mom=0.1),
        ),
        (
            "feature_transform_rows",
            dict(series_id="INDPRO", observation_date="2024-01-01", mom=0.1),
        ),
        (
            "credit_spread_rows",
            dict(instrument="BAMLH0A0HYM2", observation_date="2024-01-01", zscore=1.0),
        ),
        ("funding_stress_rows", dict(observation_date="2024-01-01", stress_score=1.0)),
        ("regime_rows", dict(observation_date="2024-01-01", composite_score=1.0)),
    ],
)
def test_recession_key_covers_each_feature_input(table, row):
    from fred_pipeline.recession_model import recession_input_key

    inputs = recession_inputs()
    inputs["ns_factor_rows"] = []
    inputs["cfg"] = replace(
        inputs["cfg"],
        ns_slope=True,
        unrate_mom=True,
        indpro_mom=True,
        hy_oas_zscore=True,
        hy_oas_instrument="BAMLH0A0HYM2",
        funding_stress=True,
        regime_composite=True,
    )
    before = recession_input_key(**inputs)
    inputs[table] = [row]
    assert recession_input_key(**inputs) != before


@pytest.mark.parametrize(
    "table",
    [
        "gold_equity_return_daily",
        "gold_equity_total_return_index",
        "gold_index_constituents",
    ],
)
def test_missing_cached_output_is_rebuilt(dependency_warehouse, table):
    wh = dependency_warehouse
    before = snapshot(wh, CACHED_TABLES)
    assert before[table]
    wh.conn.execute(f"DELETE FROM {table}")
    wh.conn.commit()
    wh.build_gold()
    assert snapshot(wh, CACHED_TABLES) == before


def test_source_membership_stays_bounded_for_large_changed_universe(
    dependency_warehouse,
):
    from fred_pipeline.io.gold_dependencies import changed_sources

    touched = dict.fromkeys(
        [f"UNRELATED_{i}" for i in range(1001)] + ["SPY:close", "SPY:AAPL"],
        "2024-01-01",
    )
    assert changed_sources(dependency_warehouse, touched) == {
        "stooq": {"SPY:close"},
        "tiingo": {"SPY:close"},
        "ishares": {"SPY:AAPL"},
    }
