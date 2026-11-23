"""Local SQLite backend — run the whole pipeline on a laptop, no Spark.

``LocalWarehouse`` implements the same :class:`fred_pipeline.warehouse.Warehouse`
surface as the Spark/Delta backend but persists to a single SQLite ``.db`` file.
It is intended for local development, demos, CI, and quickly inspecting results
without a Databricks workspace.

Design notes
------------
* Delta schemas/catalogs don't exist in SQLite, so tables are named
  ``{schema}_{name}`` (e.g. ``silver_fred_observation``) in one file.
* Silver upserts use ``INSERT ... ON CONFLICT`` on the same natural key the
  Delta MERGE uses, so re-runs are idempotent here too.
* Gold is rebuilt with the same semantics as the pure-Python spec functions in
  :mod:`fred_pipeline.transform` / :mod:`fred_pipeline.features`. When
  ``polars`` is installed (``pip install -e ".[local]"``), the vectorized
  implementations in :mod:`fred_pipeline.gold_polars` are used instead — they
  are output-identical (see ``tests/test_gold_polars_parity.py``) but far
  faster once the series universe grows past a few dozen series, since the
  daily feature matrix is a dense ``series x calendar_day`` panel. Falls back
  to the pure-Python versions automatically if polars cannot be imported.
  Set ``FRED_GOLD_ENGINE=python`` to bypass polars explicitly.
"""

from __future__ import annotations

import datetime as _dt
import hashlib
import json
import logging
import os
import sqlite3
from collections.abc import Callable, Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from itertools import islice
from typing import Any

from fred_pipeline.audit import EtlRun, EtlSeriesRun
from fred_pipeline.benchmark_as_of import (
    benchmark_as_of_date,
    select_benchmark_vintages,
)
from fred_pipeline.config import PipelineConfig
from fred_pipeline.io.gold_core import delete_series, series_predicate
from fred_pipeline.manifest import Manifest
from fred_pipeline.meta import build_meta_rows
from fred_pipeline.quality import QualityReport
from fred_pipeline.timing import timed
from fred_pipeline.performance import span, submit_with_context
from fred_pipeline.warehouse import dq_rows

log = logging.getLogger(__name__)

# spec003 Phase 2 re-baseline: per-stage timing for _build_gold_inner().
# Spec017 collects these spans during a measured run regardless of log verbosity.
# The prior
# re-baseline attempt (see specs/spec003 "Phase 2 attempt on 2026-09-12")
# only had one wall-clock number for the whole rebuild, which isn't enough
# to tell whether Phase 1 (already shipped) closed the gap or whether the
# ~18 compute_parallel functions -- several of which linear-scan the full
# `latest` list just to filter a handful of series out of it -- are now the
# dominant cost. Set FRED_GOLD_STAGE_TIMING=1 to log a `timed()` line per
# stage/per-parallel-function.
_STAGE_TIMING_ENABLED = os.environ.get("FRED_GOLD_STAGE_TIMING") == "1"

# spec003: _compute_parallel's default max_workers (min(len(tasks),
# cpu_count)) picks concurrency for wall-clock speed, not peak memory -- on
# a memory-constrained machine, N engines each holding their own
# intermediate working set (grouped series dicts, transformed arrays) alive
# at once can be the difference between fitting and an OOM kill, especially
# since these are CPU-bound pure-Python tasks where the GIL means the
# concurrency was buying uncertain wall-clock benefit in the first place
# (see spec003's Phase 4 discussion). Set FRED_GOLD_MAX_WORKERS to an
# explicit cap (1 = fully serial) to trade wall-clock time for lower peak
# memory; unset uses today's default sizing.
_MAX_WORKERS_OVERRIDE = os.environ.get("FRED_GOLD_MAX_WORKERS")
_CALENDAR_BATCH_ROWS = 1024


def _stage_timed(label: str):
    """Collect stage spans; retain the existing opt-in timing log output."""
    return timed(f"gold.{label}", logger=log, log_completion=_STAGE_TIMING_ENABLED)


def _index_by_series(rows: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """One O(n) pass building ``series_id -> [rows]`` so downstream Gold
    engines can look up their curated series in O(1) instead of each
    independently scanning all of ``rows`` (see spec003)."""
    index: dict[str, list[dict[str, Any]]] = {}
    for r in rows:
        index.setdefault(r.get("series_id"), []).append(r)
    return index


def _select_series(
    latest_by_series: dict[str, list[dict[str, Any]]], wanted: Iterable[str]
) -> list[dict[str, Any]]:
    """The rows for `wanted` series ids, via the prebuilt index -- the Local
    equivalent of the Spark backend's `_collect_latest()` SQL push-down."""
    out: list[dict[str, Any]] = []
    for sid in wanted:
        out.extend(latest_by_series.get(sid, ()))
    return out


def _gold_feature_impls():
    """("polars" | "python", daily_feature_matrix, compute_feature_transforms,
    compute_curve_spreads, compute_revision_stats).

    Prefers the polars-accelerated implementations (output-identical to the
    pure-Python spec — see tests/test_gold_polars_parity.py) when polars can
    be imported. A missing or unloadable native library selects the Python
    implementation in auto mode. FRED_GOLD_ENGINE=python forces that path;
    FRED_GOLD_ENGINE=polars requires polars to load successfully.
    In "polars" mode the functions return DataFrames (see
    ``LocalWarehouse._insert_frame``); in "python" mode they return
    ``list[dict]`` (see ``LocalWarehouse._insert``).
    """
    engine = os.environ.get("FRED_GOLD_ENGINE", "auto").lower()
    if engine not in {"auto", "python", "polars"}:
        raise ValueError("FRED_GOLD_ENGINE must be auto, python, or polars")

    if engine != "python":
        try:
            from fred_pipeline.gold_polars import (
                compute_curve_spreads_frame,
                compute_feature_transforms_frame,
                compute_revision_stats_frame,
                daily_feature_matrix_frame,
            )
        except (ImportError, OSError) as exc:
            if engine == "polars":
                raise RuntimeError(
                    "FRED_GOLD_ENGINE=polars requires a working Polars installation"
                ) from exc
            log.warning(
                "Polars is unavailable (%s); using pure-Python Gold computations", exc
            )
        else:
            return (
                "polars",
                daily_feature_matrix_frame,
                compute_feature_transforms_frame,
                compute_curve_spreads_frame,
                compute_revision_stats_frame,
            )

    from fred_pipeline.features import (
        compute_curve_spreads,
        compute_feature_transforms,
        compute_revision_stats,
    )
    from fred_pipeline.transform import daily_feature_matrix

    return (
        "python",
        daily_feature_matrix,
        compute_feature_transforms,
        compute_curve_spreads,
        compute_revision_stats,
    )


def _compute_parallel(tasks: dict[str, Callable[[], Any]]) -> dict[str, Any]:
    """Run independent Gold computations in parallel, returning by task name.

    SQLite writes stay serial in ``build_gold``; this helper is only for pure
    dict/list-in → dict/list-out engines that do not touch the connection.
    """
    if not tasks:
        return {}
    if len(tasks) == 1:
        name, fn = next(iter(tasks.items()))
        return {name: fn()}
    if _MAX_WORKERS_OVERRIDE:
        max_workers = max(1, int(_MAX_WORKERS_OVERRIDE))
    else:
        max_workers = min(len(tasks), os.cpu_count() or 1)
    out: dict[str, Any] = {}
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {submit_with_context(pool, fn): name for name, fn in tasks.items()}
        for fut in as_completed(futures):
            out[futures[fut]] = fut.result()
    return out


# DDL for the SQLite mirror of the Delta tables. Kept in one place for clarity.
_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta_fred_series (
    series_id TEXT PRIMARY KEY, title TEXT, category TEXT, frequency TEXT,
    units TEXT, active INTEGER, load_type TEXT, expected_update_frequency TEXT,
    vintage_enabled INTEGER, validation_profile TEXT, business_owner TEXT,
    technical_owner TEXT, downstream_use_case TEXT, priority INTEGER,
    restate_records INTEGER, min_value REAL, max_value REAL,
    tags TEXT, updated_at TEXT
);
CREATE TABLE IF NOT EXISTS meta_fred_manifest (
    manifest_name TEXT PRIMARY KEY, description TEXT, version INTEGER,
    source_path TEXT, series_count INTEGER, loaded_at TEXT
);
CREATE TABLE IF NOT EXISTS meta_fred_series_manifest_map (
    series_id TEXT, manifest_name TEXT, updated_at TEXT,
    PRIMARY KEY (series_id, manifest_name)
);
CREATE TABLE IF NOT EXISTS bronze_fred_api_response (
    run_id TEXT, source TEXT NOT NULL DEFAULT 'fred', series_id TEXT,
    endpoint TEXT, request_params TEXT,
    response_payload TEXT, observation_count INTEGER, payload_bytes INTEGER,
    ingested_at TEXT
);
-- spec011: ECB MID eligible-market-assets release ledger and immutable
-- attachments.  payload stores the exact downloaded bytes (compressed when
-- the source attachment is compressed); sha256/md5 are over those bytes.
CREATE TABLE IF NOT EXISTS bronze_ecb_eligible_asset_release (
    release_id TEXT PRIMARY KEY, release_url TEXT UNIQUE,
    release_type TEXT, release_title TEXT,
    release_at_local TEXT, publication_at_local TEXT,
    publication_at_utc TEXT, rss_pub_at TEXT,
    discovered_at TEXT, retrieved_at TEXT, status TEXT,
    run_id TEXT, error_detail TEXT
);
CREATE TABLE IF NOT EXISTS bronze_ecb_eligible_asset_artifact (
    release_id TEXT, artifact_kind TEXT, file_name TEXT, source_url TEXT,
    content_type TEXT, encoding TEXT, compressed_bytes INTEGER,
    uncompressed_bytes INTEGER, sha256 TEXT, md5 TEXT,
    signature_raw TEXT, signature_status TEXT, signer_subject TEXT,
    verified_at TEXT, archive_path TEXT, payload BLOB,
    retrieved_at TEXT, run_id TEXT,
    PRIMARY KEY (release_id, artifact_kind)
);
CREATE TABLE IF NOT EXISTS silver_fred_observation (
    source TEXT NOT NULL DEFAULT 'fred',
    series_id TEXT, observation_date TEXT, realtime_start TEXT,
    realtime_end TEXT, value REAL, raw_value TEXT, is_missing INTEGER,
    exact_value TEXT, row_hash TEXT, revision_number INTEGER,
    provider_valid_from TEXT, provider_valid_to TEXT,
    base_currency TEXT, quote_currency TEXT, unit_multiplier INTEGER,
    observation_status TEXT, observation_action TEXT, is_deleted INTEGER,
    observation_event_id TEXT, ingested_at TEXT, run_id TEXT,
    PRIMARY KEY (source, series_id, observation_date, realtime_start)
);
-- Immutable observed states. Compact Silver above remains the current state
-- for existing consumers; this ledger is the capture-time source of truth.
CREATE TABLE IF NOT EXISTS silver_fred_observation_history (
    observation_event_id TEXT PRIMARY KEY,
    source TEXT NOT NULL, series_id TEXT NOT NULL, observation_date TEXT NOT NULL,
    realtime_start TEXT, realtime_end TEXT, value REAL, raw_value TEXT,
    exact_value TEXT, is_missing INTEGER, row_hash TEXT, revision_number INTEGER,
    provider_valid_from TEXT, provider_valid_to TEXT,
    base_currency TEXT, quote_currency TEXT, unit_multiplier INTEGER,
    observation_status TEXT, observation_action TEXT, is_deleted INTEGER,
    ingested_at TEXT NOT NULL, run_id TEXT
);
-- spec011: accepted release coverage, compact SCD2 security versions, and
-- the independently inspectable per-release change set.
CREATE TABLE IF NOT EXISTS silver_ecb_eligible_asset_release (
    release_id TEXT PRIMARY KEY, release_url TEXT,
    release_at_local TEXT, publication_at_local TEXT,
    publication_at_utc TEXT, rss_pub_at TEXT,
    prior_release_id TEXT, is_consecutive INTEGER,
    full_count INTEGER, update_count INTEGER,
    new_count INTEGER, updated_count INTEGER, deleted_count INTEGER,
    parser_version TEXT, source_schema_hash TEXT, dictionary_hash TEXT,
    reconciliation_status TEXT, coverage_status TEXT,
    timestamp_precision TEXT, status TEXT,
    accepted_at TEXT, run_id TEXT
);
CREATE TABLE IF NOT EXISTS silver_ecb_eligible_asset_version (
    asset_key TEXT, isin_code TEXT, other_reg_number TEXT,
    is_eligible INTEGER,
    haircut_category TEXT, asset_type TEXT, reference_market TEXT,
    denomination TEXT, issuance_date TEXT, maturity_date TEXT,
    issuer_csd TEXT, coupon_definition TEXT, coupon_rate REAL,
    issuer_name TEXT, issuer_group TEXT, issuer_residence TEXT,
    guarantor_name TEXT, guarantor_group TEXT, guarantor_residence TEXT,
    non_own_use_haircut REAL, own_use_haircut REAL,
    potentially_own_usable_covered_bond TEXT, climate_factor TEXT,
    source_fields_json TEXT, source_schema_version TEXT, dictionary_hash TEXT,
    row_hash TEXT, change_type TEXT, change_origin TEXT,
    valid_from_release_id TEXT, valid_from_utc TEXT,
    valid_to_release_id TEXT, valid_to_utc TEXT,
    ingested_at TEXT, run_id TEXT,
    PRIMARY KEY (asset_key, valid_from_release_id)
);
CREATE TABLE IF NOT EXISTS silver_ecb_eligible_asset_change (
    release_id TEXT, asset_key TEXT,
    declared_change_type TEXT, computed_change_type TEXT,
    prior_row_hash TEXT, new_row_hash TEXT,
    reconciliation_status TEXT, change_origin TEXT,
    publication_at_utc TEXT, run_id TEXT,
    PRIMARY KEY (release_id, asset_key)
);
CREATE TABLE IF NOT EXISTS silver_ecb_eligible_asset_dictionary (
    dictionary_hash TEXT, domain TEXT, code TEXT,
    definition TEXT, short_definition TEXT, attributes_json TEXT,
    release_id TEXT, ingested_at TEXT,
    PRIMARY KEY (dictionary_hash, domain, code)
);
-- spec011 Phase 2: isolated historical rebuild workspace.  These objects are
-- deliberately separate from the live forward-ingestion tables; a completed
-- staging run is inspectable but cannot affect Gold until a later explicit
-- promotion step performs boundary parity checks and an atomic swap/merge.
CREATE TABLE IF NOT EXISTS silver_ecb_eligible_asset_backfill_run (
    run_id TEXT PRIMARY KEY,
    requested_from_date TEXT, requested_to_date TEXT,
    registry_sha256 TEXT, status TEXT,
    snapshot_count INTEGER, missing_count INTEGER,
    quarantined_count INTEGER, version_count INTEGER,
    change_count INTEGER, final_asset_count INTEGER,
    started_at TEXT, updated_at TEXT, completed_at TEXT,
    error_detail TEXT
);
CREATE TABLE IF NOT EXISTS silver_ecb_eligible_asset_release_stage (
    run_id TEXT, release_id TEXT, snapshot_date TEXT,
    publication_at_local TEXT, publication_at_utc TEXT,
    timestamp_precision TEXT, prior_release_id TEXT,
    is_consecutive INTEGER, full_count INTEGER,
    new_count INTEGER, updated_count INTEGER, deleted_count INTEGER,
    parser_version TEXT, source_schema_hash TEXT,
    reconciliation_status TEXT, coverage_status TEXT, status TEXT,
    source_url TEXT, source_entry_path TEXT,
    source_entry_sha256 TEXT, archive_sha256 TEXT,
    error_detail TEXT, staged_at TEXT,
    PRIMARY KEY (run_id, release_id),
    UNIQUE (run_id, snapshot_date)
);
CREATE TABLE IF NOT EXISTS silver_ecb_eligible_asset_version_stage (
    run_id TEXT, asset_key TEXT, isin_code TEXT, other_reg_number TEXT,
    is_eligible INTEGER,
    haircut_category TEXT, asset_type TEXT, reference_market TEXT,
    denomination TEXT, issuance_date TEXT, maturity_date TEXT,
    issuer_csd TEXT, coupon_definition TEXT, coupon_rate REAL,
    issuer_name TEXT, issuer_group TEXT, issuer_residence TEXT,
    guarantor_name TEXT, guarantor_group TEXT, guarantor_residence TEXT,
    non_own_use_haircut REAL, own_use_haircut REAL,
    potentially_own_usable_covered_bond TEXT, climate_factor TEXT,
    source_fields_json TEXT, source_schema_version TEXT, row_hash TEXT,
    change_type TEXT, change_origin TEXT,
    valid_from_release_id TEXT, valid_from_utc TEXT,
    valid_to_release_id TEXT, valid_to_utc TEXT,
    staged_at TEXT,
    PRIMARY KEY (run_id, asset_key, valid_from_release_id)
);
CREATE TABLE IF NOT EXISTS silver_ecb_eligible_asset_change_stage (
    run_id TEXT, release_id TEXT, asset_key TEXT,
    computed_change_type TEXT, prior_row_hash TEXT, new_row_hash TEXT,
    reconciliation_status TEXT, change_origin TEXT,
    publication_at_utc TEXT, staged_at TEXT,
    PRIMARY KEY (run_id, release_id, asset_key)
);
CREATE TABLE IF NOT EXISTS gold_fred_latest_observation (
    series_id TEXT, observation_date TEXT, value REAL, realtime_start TEXT,
    realtime_end TEXT, is_missing INTEGER, revision_number INTEGER, ingested_at TEXT
);
-- spec003 section 7: this is a pure 1:1 mirror of silver_fred_observation
-- with no independent data of its own and no internal Python reader (only
-- gold_fred_latest_observation is read back for the compute engines) -- a
-- VIEW keeps it always current for external consumers (Power BI, market_
-- terminal) at zero rebuild cost and zero duplicate storage, instead of the
-- INSERT ... SELECT full-table copy this used to require on every gold run.
-- LocalWarehouse.__init__ drops any pre-existing materialized table of this
-- name before this runs, so upgrading an existing db file is automatic.
CREATE VIEW IF NOT EXISTS gold_fred_point_in_time AS
SELECT series_id, observation_date, realtime_start, realtime_end, value,
       revision_number, is_missing, ingested_at
FROM silver_fred_observation;
CREATE TABLE IF NOT EXISTS gold_fred_macro_feature_daily (
    as_of_date TEXT, series_id TEXT, raw_value REAL, value REAL
);
CREATE TABLE IF NOT EXISTS gold_fred_feature_transforms (
    series_id TEXT, observation_date TEXT, value REAL,
    mom REAL, diff REAL, yoy REAL, zscore REAL
);
CREATE TABLE IF NOT EXISTS gold_fred_series_zscore_rolling (
    series_id TEXT, observation_date TEXT, window INTEGER,
    value REAL, change REAL, pct_change REAL, zscore REAL, percentile REAL
);
CREATE TABLE IF NOT EXISTS gold_zscore_heatmap (
    series_id TEXT, observation_date TEXT, value REAL,
    zscore_expanding REAL, percentile_expanding REAL,
    zscore_12 REAL, percentile_12 REAL,
    zscore_36 REAL, percentile_36 REAL,
    zscore_60 REAL, percentile_60 REAL,
    zscore_120 REAL, percentile_120 REAL
);
CREATE TABLE IF NOT EXISTS gold_fred_curve_spread (
    spread_name TEXT, observation_date TEXT, long_leg TEXT, short_leg TEXT, value REAL
);
CREATE TABLE IF NOT EXISTS gold_fred_cross_series_feature (
    feature_name TEXT, op TEXT, observation_date TEXT, value REAL
);
CREATE TABLE IF NOT EXISTS gold_fred_cross_series_feature_pit (
    feature_name TEXT, op TEXT, observation_date TEXT, value REAL, basis TEXT
);
CREATE TABLE IF NOT EXISTS gold_ecb_fx_reference_rate (
    observation_date TEXT NOT NULL,
    base_currency TEXT NOT NULL, quote_currency TEXT NOT NULL,
    orientation TEXT NOT NULL, rate_decimal TEXT,
    rounded_rate_decimal TEXT, rounding_policy_version TEXT NOT NULL,
    native_series_ids TEXT NOT NULL, input_event_ids TEXT NOT NULL,
    availability_state TEXT NOT NULL, quality_reason TEXT,
    PRIMARY KEY (observation_date, base_currency, quote_currency, orientation)
);
CREATE TABLE IF NOT EXISTS gold_fred_source_reconciliation (
    name TEXT, observation_date TEXT, series_a TEXT, value_a REAL,
    series_b TEXT, value_b REAL, abs_diff REAL, pct_diff REAL, diverged INTEGER
);
CREATE TABLE IF NOT EXISTS gold_fred_company_fundamentals (
    cik TEXT, concept TEXT, statement TEXT, observation_date TEXT, value REAL
);
CREATE TABLE IF NOT EXISTS gold_fred_company_ratios (
    cik TEXT, ratio_name TEXT, observation_date TEXT, value REAL
);
CREATE TABLE IF NOT EXISTS gold_fred_revision_stats (
    series_id TEXT, observation_date TEXT, revision_count INTEGER,
    first_value REAL, first_realtime_start TEXT,
    latest_value REAL, latest_realtime_start TEXT,
    revision_delta REAL, revision_pct REAL
);

-- Market-terminal analytical views (docs/market_terminal_gold_views.md):
-- star-schema dimensions + the ECON macro dashboard + the Treasury Curve Lab,
-- shaped for Power BI. Built by fred_pipeline.terminal_views (pure Python,
-- shared with the Spark backend).
CREATE TABLE IF NOT EXISTS gold_dim_series (
    series_id TEXT PRIMARY KEY, title TEXT, source TEXT, frequency TEXT,
    units TEXT, econ_category TEXT, polarity INTEGER, default_transform TEXT,
    scale TEXT, decimals INTEGER, geo TEXT, metric TEXT, notes TEXT
);
CREATE TABLE IF NOT EXISTS gold_dim_date (
    -- date identifiers
    date TEXT PRIMARY KEY, date_key INTEGER,
    -- calendar year
    year INTEGER, year_label TEXT,
    year_start_date TEXT, year_end_date TEXT,
    is_year_start INTEGER, is_year_end INTEGER, is_leap_year INTEGER,
    -- calendar quarter
    quarter INTEGER, quarter_label TEXT,
    year_quarter TEXT, year_quarter_sort INTEGER,
    quarter_start_date TEXT, quarter_end_date TEXT,
    is_quarter_start INTEGER, is_quarter_end INTEGER,
    -- calendar month
    month INTEGER, month_name TEXT, month_short_name TEXT,
    year_month TEXT, year_month_sort INTEGER,
    month_start_date TEXT, month_end_date TEXT,
    is_month_start INTEGER, is_month_end INTEGER, days_in_month INTEGER,
    -- ISO week
    iso_year INTEGER, week_of_year INTEGER, year_week TEXT,
    week_start_date TEXT, week_end_date TEXT,
    is_week_start INTEGER, is_week_end INTEGER,
    -- day
    day_of_month INTEGER, day_of_year INTEGER,
    day_name TEXT, day_short_name TEXT,
    day_of_week_iso INTEGER, day_of_week_sun INTEGER,
    is_weekday INTEGER, is_weekend INTEGER,
    -- US Federal fiscal year (October start)
    fiscal_year INTEGER, fiscal_year_label TEXT,
    fiscal_quarter INTEGER, fiscal_quarter_label TEXT, fiscal_month INTEGER,
    fiscal_year_quarter_sort INTEGER,
    fiscal_year_start_date TEXT, fiscal_year_end_date TEXT,
    fiscal_quarter_start_date TEXT, fiscal_quarter_end_date TEXT,
    is_fiscal_year_start INTEGER, is_fiscal_year_end INTEGER,
    is_fiscal_quarter_start INTEGER, is_fiscal_quarter_end INTEGER,
    -- NBER recession (NULL = unknown / not yet ingested)
    is_recession INTEGER,
    -- quant/derivatives marker dates (calendar-agnostic)
    is_imm_date INTEGER, is_monthly_option_expiry INTEGER, is_triple_witching INTEGER
);
CREATE TABLE IF NOT EXISTS gold_market_calendar (
    calendar_name TEXT, calendar_date TEXT, is_weekend INTEGER,
    is_holiday INTEGER, holiday_name TEXT, day_type TEXT,
    is_business_day INTEGER, prior_business_day TEXT, next_business_day TEXT,
    t2_settle_date TEXT, business_day_of_month INTEGER,
    business_days_in_month INTEGER, is_first_business_day_of_month INTEGER,
    is_last_business_day_of_month INTEGER, is_last_business_day_of_quarter INTEGER,
    is_last_business_day_of_year INTEGER
);
CREATE TABLE IF NOT EXISTS gold_macro_indicator_dashboard (
    series_id TEXT, econ_category TEXT, polarity INTEGER,
    default_transform TEXT, as_of_date TEXT, latest_date TEXT,
    latest_value REAL, prior_date TEXT, prior_value REAL, change_abs REAL,
    change_pct REAL, yoy_pct REAL, zscore REAL, percentile REAL,
    surprise REAL, surprise_z REAL, direction_is_good INTEGER,
    spark_min REAL, spark_max REAL, staleness_days INTEGER, realtime_start TEXT
);
CREATE TABLE IF NOT EXISTS gold_macro_indicator_sparkline (
    series_id TEXT, point_index INTEGER, observation_date TEXT, value REAL
);
CREATE TABLE IF NOT EXISTS gold_macro_category_summary (
    econ_category TEXT, as_of_date TEXT, n_series INTEGER,
    n_improving INTEGER, n_deteriorating INTEGER, breadth_pct REAL,
    avg_zscore REAL, surprise_index REAL
);
CREATE TABLE IF NOT EXISTS gold_treasury_curve (
    as_of_date TEXT, tenor_label TEXT, tenor_months INTEGER,
    series_id TEXT, yield_pct REAL
);
CREATE TABLE IF NOT EXISTS gold_treasury_curve_metrics (
    as_of_date TEXT, level REAL, slope_10y2y REAL, slope_10y3m REAL,
    curvature_2_5_10 REAL, butterfly_2_10_30 REAL,
    is_inverted_10y2y INTEGER, is_inverted_10y3m INTEGER,
    is_recession INTEGER, curve_move TEXT
);
CREATE TABLE IF NOT EXISTS gold_yield_curve_ns_factors (
    observation_date TEXT, beta0 REAL, beta1 REAL, beta2 REAL,
    lambda REAL, lambda_estimated INTEGER, fit_rmse REAL,
    n_tenors INTEGER, fit_valid INTEGER
);
CREATE TABLE IF NOT EXISTS gold_curve_spread_daily (
    spread_name TEXT, observation_date TEXT, long_leg TEXT, short_leg TEXT,
    value REAL, value_bps REAL, zscore REAL, percentile REAL,
    is_inverted INTEGER, inversion_run INTEGER, is_recession INTEGER
);
CREATE TABLE IF NOT EXISTS gold_spread_inversion_episode (
    spread_name TEXT, long_leg TEXT, short_leg TEXT, episode_number INTEGER,
    start_date TEXT, end_date TEXT, last_inverted_date TEXT,
    observation_count INTEGER, calendar_days INTEGER,
    trough_value REAL, trough_bps REAL, trough_date TEXT,
    is_ongoing INTEGER, recession_overlap INTEGER
);
CREATE TABLE IF NOT EXISTS gold_benchmark_rate_board (
    series_id TEXT, rate_label TEXT, rate_category TEXT,
    benchmark_series TEXT, as_of_date TEXT, latest_date TEXT,
    latest_value REAL, prior_value REAL, change_bps REAL, trend TEXT,
    spread_to_benchmark_bps REAL, zscore REAL, percentile REAL,
    regime TEXT, staleness_days INTEGER, source TEXT, latest_revision_start TEXT,
    latest_ingested_at TEXT, history_unknown_vintage_count INTEGER
);
CREATE TABLE IF NOT EXISTS gold_funding_tape_daily (
    metric_name TEXT, metric_type TEXT, observation_date TEXT,
    value REAL, zscore REAL, percentile REAL
);
CREATE TABLE IF NOT EXISTS gold_funding_stress_daily (
    observation_date TEXT, composite_z REAL, stress_score REAL,
    stress_bucket TEXT, n_components INTEGER
);
CREATE TABLE IF NOT EXISTS gold_mmkt_rate_snapshot (
    instrument_id TEXT, label TEXT, instrument_class TEXT, tenor_days INTEGER,
    series_id TEXT, quoted_basis TEXT, quoted_rate_pct REAL,
    normalized_basis TEXT, mm_yield_pct REAL, conversion TEXT,
    observation_date TEXT, as_of_date TEXT, staleness_days INTEGER,
    max_staleness_days INTEGER, status TEXT, status_detail TEXT
);
CREATE TABLE IF NOT EXISTS gold_credit_spread_daily (
    instrument TEXT, series_id TEXT, category TEXT, observation_date TEXT,
    oas_pct REAL, oas_bps REAL, change_bps REAL, zscore REAL,
    percentile REAL, is_stress_episode INTEGER, is_recession INTEGER
);
CREATE TABLE IF NOT EXISTS gold_inflation_explorer (
    series_id TEXT, item_label TEXT, parent_item TEXT,
    hierarchy_level INTEGER, basket TEXT, sa_nsa TEXT, observation_date TEXT,
    index_value REAL, mom_pct REAL, yoy_pct REAL, mom_accel REAL,
    yoy_accel REAL, three_month_annualized REAL, weight REAL,
    contribution_pp REAL
);
CREATE TABLE IF NOT EXISTS gold_inflation_contribution (
    observation_date TEXT, basket TEXT, sa_nsa TEXT, series_id TEXT,
    item_label TEXT, contribution_pp REAL, rank_in_month INTEGER,
    is_headline_total INTEGER
);
CREATE TABLE IF NOT EXISTS gold_curve_spread_rolling (
    spread_name TEXT, observation_date TEXT, window INTEGER,
    value REAL, change REAL, pct_change REAL, zscore REAL
);
CREATE TABLE IF NOT EXISTS gold_credit_spread_rolling (
    instrument TEXT, series_id TEXT, observation_date TEXT, window INTEGER,
    oas_bps REAL, change_bps REAL, pct_change REAL, zscore REAL
);
CREATE TABLE IF NOT EXISTS gold_treasury_curve_rolling (
    tenor_label TEXT, tenor_months INTEGER, series_id TEXT,
    observation_date TEXT, window INTEGER,
    yield_pct REAL, change REAL, pct_change REAL, zscore REAL
);
CREATE TABLE IF NOT EXISTS gold_macro_regime_daily (
    observation_date TEXT, growth_score REAL, inflation_score REAL,
    liquidity_score REAL, credit_score REAL, policy_score REAL,
    composite_score REAL, regime_name TEXT, regime_confidence REAL
);
CREATE TABLE IF NOT EXISTS gold_series_correlation (
    series_a TEXT, series_b TEXT, transform_a TEXT, transform_b TEXT,
    window INTEGER, observation_date TEXT, correlation REAL, n_obs INTEGER
);
CREATE TABLE IF NOT EXISTS gold_series_lead_lag (
    series_a TEXT, series_b TEXT, transform_a TEXT, transform_b TEXT,
    lag INTEGER, cross_correlation REAL, n_obs INTEGER, best_lag INTEGER,
    granger_f_ab REAL, granger_p_ab REAL, granger_f_ba REAL,
    granger_p_ba REAL, as_of_date TEXT
);
CREATE TABLE IF NOT EXISTS gold_series_structural_breaks (
    series_a TEXT, series_b TEXT, transform_a TEXT, transform_b TEXT,
    test_type TEXT, break_date TEXT,
    f_stat REAL, p_value REAL, pre_n INTEGER, post_n INTEGER,
    pre_mean_a REAL, post_mean_a REAL, pre_mean_b REAL, post_mean_b REAL,
    cusum_max REAL, is_significant INTEGER NOT NULL DEFAULT 0,
    as_of_date TEXT
);
-- FOMC rate probabilities (option A, no CME connector; config/fomc.yml).
CREATE TABLE IF NOT EXISTS gold_fomc_probability (
    meeting_date TEXT, target_lower_bps INTEGER, target_upper_bps INTEGER,
    outcome_bps INTEGER, probability REAL, model_vintage TEXT, n_inputs INTEGER
);
CREATE TABLE IF NOT EXISTS gold_fomc_meeting_path (
    meeting_date TEXT, implied_rate REAL, implied_move_bps REAL,
    cumulative_move_bps REAL, model_vintage TEXT
);
CREATE TABLE IF NOT EXISTS gold_global_inflation (
    country TEXT, iso3 TEXT, region TEXT, series_id TEXT,
    observation_date TEXT, cpi_yoy_pct REAL, change_pp REAL, trend TEXT,
    streak INTEGER, target_pct REAL, vs_target_pp REAL
);
CREATE TABLE IF NOT EXISTS gold_global_policy_rates (
    country TEXT, iso3 TEXT, region TEXT, series_id TEXT,
    observation_date TEXT, policy_rate_pct REAL, change_bps REAL,
    last_move_bps REAL, stance TEXT, real_rate_pct REAL
);
CREATE TABLE IF NOT EXISTS gold_powerbi_catalog (
    object_name TEXT PRIMARY KEY, object_type TEXT, module TEXT,
    grain TEXT, intended_visual TEXT, description TEXT
);
CREATE TABLE IF NOT EXISTS gold_equity_return_daily (
    ticker TEXT, observation_date TEXT, close REAL, price_change REAL,
    price_return REAL, price_return_index REAL
);
CREATE TABLE IF NOT EXISTS gold_index_constituents (
    index_etf TEXT, constituent TEXT, observation_date TEXT,
    weight_pct REAL, weight_rank INTEGER, is_latest_snapshot INTEGER
);
CREATE TABLE IF NOT EXISTS gold_equity_total_return_index (
    ticker TEXT, observation_date TEXT, close REAL, dividend REAL,
    split_factor REAL, price_return REAL, total_return REAL,
    price_return_index REAL, total_return_index REAL,
    trailing_12m_dividend REAL, dividend_yield_pct REAL
);
CREATE TABLE IF NOT EXISTS gold_equal_weight_participation_daily (
    observation_date TEXT, window_sessions INTEGER,
    rsp_total_return_pct REAL, spy_total_return_pct REAL,
    excess_return_pp REAL
);
CREATE TABLE IF NOT EXISTS gold_equity_price_reconciliation (
    ticker TEXT, observation_date TEXT,
    stooq_close REAL, tiingo_adj_close REAL,
    abs_diff REAL, pct_diff REAL, diverged INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS gold_realized_volatility (
    ticker TEXT, observation_date TEXT, window INTEGER, realized_vol_pct REAL
);
CREATE TABLE IF NOT EXISTS gold_implied_realized_vol_gap_daily (
    observation_date TEXT, realized_window_sessions INTEGER,
    vix_implied_vol_pct REAL, spy_realized_vol_pct REAL, gap_pp REAL
);

-- ML pipeline (handoff.md "ML Extensions Sub-Plan"):
-- ML-0 feature matrix, ML-2 PCA factor scores/loadings, ML-4 anomaly scores.
CREATE TABLE IF NOT EXISTS gold_ml_feature_matrix (
    observation_date TEXT, feature_name TEXT, series_id TEXT,
    transform TEXT, value REAL
);
CREATE TABLE IF NOT EXISTS gold_macro_factor_scores (
    observation_date TEXT, factor INTEGER, score REAL,
    explained_variance_ratio REAL, cumulative_variance_ratio REAL, n_obs INTEGER
);
CREATE TABLE IF NOT EXISTS gold_macro_factor_loadings (
    observation_date TEXT, factor INTEGER, feature_name TEXT, loading REAL
);
CREATE TABLE IF NOT EXISTS gold_macro_anomaly_scores (
    observation_date TEXT, mahalanobis_d2 REAL, chi2_df INTEGER,
    p_value REAL, is_anomaly INTEGER NOT NULL DEFAULT 0, n_factors_used INTEGER
);
CREATE TABLE IF NOT EXISTS gold_equity_factor_attribution (
    ticker TEXT, observation_date TEXT, window INTEGER, factor INTEGER,
    beta REAL, t_stat REAL, alpha REAL, r_squared REAL, n_obs INTEGER
);
CREATE TABLE IF NOT EXISTS gold_equity_factor_implied_return (
    ticker TEXT, observation_date TEXT, window INTEGER,
    implied_return REAL, factor_return REAL, alpha_return REAL,
    realized_return REAL, residual_return REAL
);
CREATE TABLE IF NOT EXISTS gold_recession_probability_daily (
    observation_date TEXT, recession_prob REAL, prob_recession_3m REAL,
    prob_recession_6m REAL, prob_recession_12m REAL, logit_score REAL,
    n_features INTEGER, n_obs_training INTEGER, model_vintage TEXT,
    is_backfilled INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS gold_inflation_forecast (
    series_id TEXT, forecast_date TEXT, horizon_months INTEGER,
    forecast_value REAL, lower_80 REAL, upper_80 REAL, lower_95 REAL,
    upper_95 REAL, model_type TEXT, lag_order INTEGER,
    model_vintage TEXT, n_obs_training INTEGER
);

-- Forward-looking economic release calendar (terminal module CAL). Not
-- point-in-time (it's a re-fetched schedule, not a revised observation) —
-- fetched_at stamps staleness. Written directly by FredPipeline.run() via
-- Warehouse.write_release_calendar(), not by build_gold().
CREATE TABLE IF NOT EXISTS gold_release_calendar (
    release_id INTEGER, release_name TEXT, release_date TEXT,
    importance TEXT, econ_category TEXT, representative_series_id TEXT,
    is_future INTEGER, fetched_at TEXT
);

CREATE TABLE IF NOT EXISTS audit_etl_run (
    run_id TEXT PRIMARY KEY, environment TEXT, manifest_path TEXT,
    triggered_by TEXT, status TEXT, started_at TEXT, ended_at TEXT,
    duration_seconds REAL, series_total INTEGER, series_succeeded INTEGER,
    series_failed INTEGER, series_skipped_not_due INTEGER, error_message TEXT
);
CREATE TABLE IF NOT EXISTS audit_run_performance (
    run_id TEXT PRIMARY KEY, started_at TEXT, ended_at TEXT, status TEXT,
    processing_seconds REAL, comparison_key TEXT, metadata_json TEXT,
    summary_json TEXT, delivery_json TEXT
);
CREATE TABLE IF NOT EXISTS audit_run_span (
    span_id TEXT PRIMARY KEY, run_id TEXT, parent_span_id TEXT, name TEXT,
    source TEXT, series_id TEXT, table_name TEXT, status TEXT,
    started_at TEXT, ended_at TEXT, offset_seconds REAL, duration_seconds REAL,
    attributes_json TEXT, error_type TEXT
);
CREATE INDEX IF NOT EXISTS idx_performance_comparison ON audit_run_performance(comparison_key, started_at);
CREATE INDEX IF NOT EXISTS idx_performance_run_span ON audit_run_span(run_id);
CREATE TABLE IF NOT EXISTS audit_etl_series_run (
    run_id TEXT, series_id TEXT, status TEXT, load_type TEXT, started_at TEXT,
    ended_at TEXT, duration_seconds REAL, observations_extracted INTEGER,
    rows_written_bronze INTEGER, rows_merged_silver INTEGER, dq_passed INTEGER,
    error_message TEXT
);
CREATE TABLE IF NOT EXISTS audit_data_quality_result (
    run_id TEXT, series_id TEXT, check_name TEXT, passed INTEGER,
    severity TEXT, message TEXT, metric_value REAL
);
CREATE TABLE IF NOT EXISTS audit_query_log (
    queried_at TEXT, query_text_hash TEXT, caller TEXT
);
CREATE TABLE IF NOT EXISTS meta_fred_series_lifecycle (
    series_id TEXT, fred_title TEXT, fred_frequency TEXT, fred_units TEXT,
    seasonal_adjustment TEXT, observation_start TEXT, observation_end TEXT,
    last_updated TEXT, popularity INTEGER, discontinued INTEGER,
    days_since_last_observation INTEGER, is_stale INTEGER, checked_at TEXT
);
CREATE TABLE IF NOT EXISTS meta_fred_series_drift (
    series_id TEXT, field TEXT, manifest_value TEXT, fred_value TEXT,
    kind TEXT, severity TEXT, detected_at TEXT
);
CREATE TABLE IF NOT EXISTS meta_series_staleness (
    source TEXT, series_id TEXT, frequency TEXT, latest_observation_date TEXT,
    days_since_last_observation INTEGER, is_stale INTEGER, has_data INTEGER,
    checked_at TEXT
);

-- SQLite equivalents of the Delta-only gold.v_* views in sql/60_views.sql
-- (SQLite has no CREATE OR REPLACE VIEW, so these use IF NOT EXISTS and are
-- expected to stay in sync with that file by hand).
CREATE VIEW IF NOT EXISTS gold_v_latest_revised AS
WITH ranked AS (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY series_id, observation_date
        ORDER BY realtime_start DESC
    ) AS rn
    FROM silver_fred_observation
)
SELECT series_id, observation_date, value, realtime_start, realtime_end,
       is_missing, revision_number, ingested_at
FROM ranked
WHERE rn = 1;

CREATE VIEW IF NOT EXISTS gold_v_point_in_time AS
SELECT series_id, observation_date, realtime_start, realtime_end, value,
       revision_number, is_missing, ingested_at
FROM silver_fred_observation;

CREATE VIEW IF NOT EXISTS gold_v_series_latest_value AS
WITH latest AS (
    SELECT series_id, observation_date, value,
        ROW_NUMBER() OVER (
            PARTITION BY series_id ORDER BY observation_date DESC
        ) AS rn
    FROM gold_v_latest_revised
    WHERE is_missing = false
)
SELECT series_id, observation_date, value
FROM latest
WHERE rn = 1;

CREATE VIEW IF NOT EXISTS gold_v_series_revision_summary AS
SELECT series_id,
    COUNT(*)               AS observation_count,
    AVG(revision_count)    AS avg_revision_count,
    MAX(revision_count)    AS max_revision_count,
    AVG(ABS(revision_pct)) AS avg_abs_revision_pct,
    MAX(ABS(revision_pct)) AS max_abs_revision_pct
FROM gold_fred_revision_stats
GROUP BY series_id;

-- Multi-source coverage & freshness dashboard: latest observation, count, and a
-- staleness verdict per (source, series_id), using the manifest cadence from
-- meta. Mirrors gold.v_source_coverage in sql/60_views.sql.
CREATE VIEW IF NOT EXISTS gold_v_source_coverage AS
WITH per_series AS (
    SELECT source, series_id,
           MAX(observation_date)            AS latest_observation_date,
           COUNT(DISTINCT observation_date) AS observation_count
    FROM silver_fred_observation
    GROUP BY source, series_id
),
aged AS (
    SELECT p.source, p.series_id, m.category, m.frequency,
           p.latest_observation_date, p.observation_count,
           CAST(julianday('now') - julianday(p.latest_observation_date) AS INTEGER)
               AS days_since_last
    FROM per_series p
    LEFT JOIN meta_fred_series m ON m.series_id = p.series_id
)
SELECT source, series_id, category, frequency, latest_observation_date,
       observation_count, days_since_last,
       CASE
         WHEN frequency IN ('d','daily')       AND days_since_last > 10  THEN 1
         WHEN frequency IN ('w','weekly')      AND days_since_last > 21  THEN 1
         WHEN frequency IN ('bw','biweekly')   AND days_since_last > 30  THEN 1
         WHEN frequency IN ('m','monthly')     AND days_since_last > 75  THEN 1
         WHEN frequency IN ('q','quarterly')   AND days_since_last > 200 THEN 1
         WHEN frequency IN ('sa','semiannual') AND days_since_last > 380 THEN 1
         WHEN frequency IN ('a','annual')      AND days_since_last > 550 THEN 1
         ELSE 0
       END AS is_stale
FROM aged;

-- Cross-company ranks/percentiles of each SEC-derived ratio within each period.
-- Mirrors gold.v_company_ratio_ranks in sql/60_views.sql.
CREATE VIEW IF NOT EXISTS gold_v_company_ratio_ranks AS
SELECT cik, ratio_name, observation_date, value,
       PERCENT_RANK() OVER (
           PARTITION BY ratio_name, observation_date ORDER BY value
       ) AS pct_rank,
       ROW_NUMBER() OVER (
           PARTITION BY ratio_name, observation_date ORDER BY value DESC
       ) AS rank_desc
FROM gold_fred_company_ratios;

-- spec011: consumer-facing ECB eligible-security history.  The history view
-- intentionally retains ineligible tombstones; current filters them out.
CREATE VIEW IF NOT EXISTS gold_ecb_eligible_security_history AS
SELECT v.*,
       at.definition AS asset_type_label,
       hc.definition AS haircut_category_label,
       rm.definition AS reference_market_label,
       cd.definition AS coupon_definition_label
FROM silver_ecb_eligible_asset_version v
LEFT JOIN silver_ecb_eligible_asset_dictionary at
  ON at.dictionary_hash = v.dictionary_hash
 AND at.domain = 'assetTypes' AND at.code = v.asset_type
LEFT JOIN silver_ecb_eligible_asset_dictionary hc
  ON hc.dictionary_hash = v.dictionary_hash
 AND hc.domain = 'assetHaircutCategories' AND hc.code = v.haircut_category
LEFT JOIN silver_ecb_eligible_asset_dictionary rm
  ON rm.dictionary_hash = v.dictionary_hash
 AND rm.domain = 'assetReferenceMarkets' AND rm.code = v.reference_market
LEFT JOIN silver_ecb_eligible_asset_dictionary cd
  ON cd.dictionary_hash = v.dictionary_hash
 AND cd.domain = 'assetCouponDefinitions' AND cd.code = v.coupon_definition;
CREATE VIEW IF NOT EXISTS gold_ecb_eligible_security_current AS
SELECT * FROM gold_ecb_eligible_security_history
WHERE valid_to_utc IS NULL AND is_eligible = 1;
CREATE VIEW IF NOT EXISTS gold_ecb_eligible_security_change AS
SELECT * FROM silver_ecb_eligible_asset_change;
CREATE VIEW IF NOT EXISTS gold_ecb_eligible_security_coverage AS
SELECT * FROM silver_ecb_eligible_asset_release;

-- Tier-7: indexes on the core query paths.
--
-- gold_v_latest_revised: ROW_NUMBER() OVER (PARTITION BY series_id ORDER BY realtime_start DESC)
--   → covering index lets SQLite sort each partition without a full table scan.
-- read_silver / merge_silver: filter + sort on (series_id, observation_date).
-- restate_start: DISTINCT observation_date WHERE series_id = ? ORDER BY DESC LIMIT N.
-- gold_fred_latest_observation: read by series_id in Gold rebuild + downstream joins.
-- gold_macro_factor_scores: queried by observation_date in anomaly + attribution.
-- gold_equity_factor_attribution: queried by (ticker, window) in implied-return.
CREATE INDEX IF NOT EXISTS ix_silver_obs_sid_rt
    ON silver_fred_observation(series_id, realtime_start DESC);
CREATE INDEX IF NOT EXISTS ix_silver_obs_sid_date
    ON silver_fred_observation(series_id, observation_date);
CREATE INDEX IF NOT EXISTS ix_gold_latest_sid
    ON gold_fred_latest_observation(series_id);
CREATE INDEX IF NOT EXISTS ix_factor_scores_date
    ON gold_macro_factor_scores(observation_date);
CREATE INDEX IF NOT EXISTS ix_equity_attr_ticker_window
    ON gold_equity_factor_attribution(ticker, window);

-- spec003 Phase 3 (Incremental Gold): per-(table, entity) checkpoint state
-- for tables that opt into row-range incremental restatement instead of a
-- full rebuild every gold run. entity_key is series_id for single-series
-- tables, or a composite key (e.g. a spread name) for config-group tables.
-- frontier_date is the last observation_date already incorporated;
-- state_json holds whatever resumable state that table's engine needs
-- (Welford n/mean/m2, a sorted value list for percentile rank, ...).
-- config_hash invalidates the checkpoint automatically when the relevant
-- config file changes, rather than silently serving stale incremental
-- output.
CREATE TABLE IF NOT EXISTS gold_incremental_checkpoint (
    table_name TEXT, entity_key TEXT, frontier_date TEXT,
    state_json TEXT, config_hash TEXT, updated_at TEXT,
    PRIMARY KEY (table_name, entity_key)
);

-- Single-row watermark: the max silver_fred_observation.ingested_at
-- incorporated as of the last successful gold build. Bounds the
-- touched-series query below so a routine run doesn't rescan all of Silver
-- to find out what changed.
CREATE TABLE IF NOT EXISTS gold_build_watermark (
    id INTEGER PRIMARY KEY CHECK (id = 1), max_ingested_at TEXT
);

-- Spec018: replace only changed series, with bounded date-ordered lookups.
CREATE INDEX IF NOT EXISTS ix_gold_daily_sid_date
    ON gold_fred_macro_feature_daily(series_id, as_of_date);
CREATE INDEX IF NOT EXISTS ix_gold_transforms_sid_date
    ON gold_fred_feature_transforms(series_id, observation_date);
CREATE INDEX IF NOT EXISTS ix_gold_zscore_sid_date
    ON gold_fred_series_zscore_rolling(series_id, observation_date);
CREATE INDEX IF NOT EXISTS ix_gold_heatmap_sid_date
    ON gold_zscore_heatmap(series_id, observation_date);
CREATE INDEX IF NOT EXISTS ix_gold_revision_sid_date
    ON gold_fred_revision_stats(series_id, observation_date);

-- Required for "what changed since the last gold build" to be an index
-- lookup instead of a full scan of silver_fred_observation. Building this
-- against a pre-existing large db file is a one-time cost on next open.
CREATE INDEX IF NOT EXISTS ix_silver_obs_ingested_at
    ON silver_fred_observation(ingested_at);

-- spec007 (due-date gating on extraction): "last successful pull per
-- series" needs (series_id, ingested_at) -- ix_silver_obs_ingested_at above
-- is shaped for "all series touched after one global watermark," not a
-- per-series MAX(...) GROUP BY, and neither ix_silver_obs_sid_rt nor
-- ix_silver_obs_sid_date carries ingested_at at all.
CREATE INDEX IF NOT EXISTS ix_silver_obs_sid_ingested
    ON silver_fred_observation(series_id, ingested_at);
CREATE INDEX IF NOT EXISTS ix_ecb_asset_version_interval
    ON silver_ecb_eligible_asset_version(asset_key, valid_from_utc, valid_to_utc);
CREATE INDEX IF NOT EXISTS ix_ecb_asset_version_open
    ON silver_ecb_eligible_asset_version(valid_to_utc, is_eligible);
CREATE INDEX IF NOT EXISTS ix_ecb_asset_release_publication
    ON silver_ecb_eligible_asset_release(publication_at_utc);
CREATE INDEX IF NOT EXISTS ix_ecb_asset_change_publication
    ON silver_ecb_eligible_asset_change(publication_at_utc, computed_change_type);
CREATE INDEX IF NOT EXISTS ix_ecb_asset_stage_release_date
    ON silver_ecb_eligible_asset_release_stage(run_id, snapshot_date);
CREATE INDEX IF NOT EXISTS ix_ecb_asset_stage_version_interval
    ON silver_ecb_eligible_asset_version_stage(
        run_id, asset_key, valid_from_utc, valid_to_utc
    );
CREATE INDEX IF NOT EXISTS ix_ecb_asset_stage_version_open
    ON silver_ecb_eligible_asset_version_stage(run_id, valid_to_utc, is_eligible);
"""


def _encode(value: Any) -> Any:
    """Coerce a Python value into something SQLite can store."""
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (_dt.datetime, _dt.date)):
        return value.isoformat()
    if isinstance(value, (list, dict)):
        return json.dumps(value)
    return value


class LocalWarehouse:
    supports_incremental_audit = True

    """A SQLite-file implementation of the Warehouse protocol."""

    def __init__(self, config: PipelineConfig, db_path: str = "fred_local.db"):
        self.config = config
        self.db_path = db_path
        self.conn = sqlite3.connect(db_path)
        self.conn.row_factory = sqlite3.Row
        # Tier-6 SQLite performance tuning: WAL journal, relaxed fsync,
        # 64 MB page cache, 256 MB mmap.  These survive reconnects via the
        # journal_mode pragma (WAL is persisted); the others are session-level.
        self.conn.execute("PRAGMA journal_mode=WAL")
        self.conn.execute("PRAGMA synchronous=NORMAL")
        self.conn.execute("PRAGMA cache_size=-65536")  # 64 MB
        self.conn.execute("PRAGMA mmap_size=268435456")  # 256 MB
        self._defer_commits = False
        self._migrate_point_in_time_table_to_view()
        self.conn.executescript(_SCHEMA)
        self._apply_additive_migrations()
        self.conn.commit()

    # ---- schema migrations ----------------------------------------------

    # Columns added to an existing table after that table shipped. ``_SCHEMA``
    # uses CREATE TABLE IF NOT EXISTS, which is a no-op against a database file
    # created by an earlier version -- so a new column would be missing there
    # and every insert would fail with "table X has no column named Y". SQLite
    # supports ADD COLUMN cheaply (metadata-only), so replay the additions on
    # open. Additive only: renames and drops still need a rebuild.
    _ADDED_COLUMNS: tuple[tuple[str, str, str], ...] = (
        ("gold_benchmark_rate_board", "source", "TEXT"),
        ("gold_benchmark_rate_board", "latest_revision_start", "TEXT"),
        ("gold_benchmark_rate_board", "latest_ingested_at", "TEXT"),
        ("gold_benchmark_rate_board", "history_unknown_vintage_count", "INTEGER"),
        # (table, column, type) -- geo landed with the REGIONAL series catalog.
        ("gold_dim_series", "geo", "TEXT"),
        # metric disambiguates measures that share an econ_category (REGIONAL
        # spans unemployment, activity and house prices).
        ("gold_dim_series", "metric", "TEXT"),
        # quant/derivatives marker dates, added alongside gold_market_calendar
        # (commit 0773630) without a matching migration entry -- every Gold
        # rebuild against a pre-existing local db failed on this table with
        # "table gold_dim_date has no column named is_imm_date" until now.
        ("gold_dim_date", "is_imm_date", "INTEGER"),
        ("gold_dim_date", "is_monthly_option_expiry", "INTEGER"),
        ("gold_dim_date", "is_triple_witching", "INTEGER"),
        # spec007: due-date gating's skip count, added to EtlRun after
        # audit_etl_run first shipped.
        ("audit_etl_run", "series_skipped_not_due", "INTEGER"),
        # Spec015: additive ECB FX semantics and immutable capture identity.
        ("silver_fred_observation", "exact_value", "TEXT"),
        ("silver_fred_observation", "provider_valid_from", "TEXT"),
        ("silver_fred_observation", "provider_valid_to", "TEXT"),
        ("silver_fred_observation", "base_currency", "TEXT"),
        ("silver_fred_observation", "quote_currency", "TEXT"),
        ("silver_fred_observation", "unit_multiplier", "INTEGER"),
        ("silver_fred_observation", "observation_status", "TEXT"),
        ("silver_fred_observation", "observation_action", "TEXT"),
        ("silver_fred_observation", "is_deleted", "INTEGER"),
        ("silver_fred_observation", "observation_event_id", "TEXT"),
    )

    def _migrate_point_in_time_table_to_view(self) -> None:
        """A database file created before gold_fred_point_in_time became a
        VIEW (see _SCHEMA) still has it as a real TABLE; `CREATE VIEW IF NOT
        EXISTS` would collide with that name, so drop the table first. Its
        rows are always exactly reconstructable from Silver, so this loses
        nothing -- the view that replaces it in `executescript(_SCHEMA)`
        (run immediately after this) computes the identical projection."""
        row = self.conn.execute(
            "SELECT type FROM sqlite_master WHERE name = 'gold_fred_point_in_time'"
        ).fetchone()
        if row is not None and row[0] == "table":
            self.conn.execute("DROP TABLE gold_fred_point_in_time")
            self.conn.commit()

    def _apply_additive_migrations(self) -> None:
        for table, column, coltype in self._ADDED_COLUMNS:
            existing = {
                row[1] for row in self.conn.execute(f"PRAGMA table_info({table})")
            }
            if not existing:
                continue  # table absent entirely; _SCHEMA just created it
            if column not in existing:
                self.conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {coltype}")
        self._backfill_observation_history()

    def _backfill_observation_history(self) -> None:
        """Seed legacy compact Silver as its one known captured state.

        Earlier databases cannot recreate overwritten states that were never
        retained. This additive migration preserves the latest available state
        with its original capture timestamp and lets future updates append
        losslessly.
        """
        from fred_pipeline.data.observation_history import observation_event

        # This migration is intentionally one-time. Re-reading and attempting
        # to reinsert every compact row on each warehouse open is needlessly
        # expensive for an established database.
        if self.conn.execute(
            "SELECT 1 FROM silver_fred_observation_history LIMIT 1"
        ).fetchone():
            return
        rows = self._read("silver_fred_observation")
        events = [observation_event(row) for row in rows]
        if events:
            self._insert(
                "silver_fred_observation_history",
                events,
                upsert_keys=["observation_event_id"],
                conflict_where="0",
            )

    # ---- low-level helpers ---------------------------------------------

    @timed(
        "warehouse.write",
        log_completion=False,
        attributes=lambda self, table, *_a, **_k: {"table": table},
        count_result="rows_written",
    )
    def _insert(
        self,
        table: str,
        rows: Sequence[dict[str, Any]],
        upsert_keys: Sequence[str] | None = None,
        conflict_where: str | None = None,
    ) -> int:
        if not rows:
            return 0
        cols = list(rows[0].keys())
        collist = ", ".join(cols)
        placeholders = ", ".join(["?"] * len(cols))
        sql = f"INSERT INTO {table} ({collist}) VALUES ({placeholders})"
        if upsert_keys:
            updates = ", ".join(
                f"{c}=excluded.{c}" for c in cols if c not in upsert_keys
            )
            conflict = ", ".join(upsert_keys)
            sql += f" ON CONFLICT({conflict}) DO UPDATE SET {updates}"
            # spec003 Phase 3: gate the update on genuine content change (only
            # merge_silver passes this). Without it, ON CONFLICT unconditionally
            # rewrites ingested_at/run_id on a byte-identical re-upsert, which
            # would make "series touched since the last Gold build" mean
            # "every series, every run" -- restate_last_n re-pulls the trailing
            # ~90 observations of nearly every series every run regardless of
            # whether any value changed. `IS NOT` (not `!=`) is required for
            # correct NULL handling.
            if conflict_where:
                sql += f" WHERE {conflict_where}"
        data = [tuple(_encode(r.get(c)) for c in cols) for r in rows]
        self.conn.executemany(sql, data)
        if not self._defer_commits:
            self.conn.commit()
        return len(rows)

    def _insert_calendar_rows(self, table: str, rows: Iterable[dict[str, Any]]) -> int:
        """Bound SQLite row materialization inside the caller's Gold transaction."""
        if not self._defer_commits:
            raise RuntimeError("Calendar writes require the Gold transaction")
        iterator = iter(rows)
        count = 0
        while batch := list(islice(iterator, _CALENDAR_BATCH_ROWS)):
            count += self._insert(table, batch)
            # Release this batch before materializing the next one.
            del batch
        return count

    @timed(
        "warehouse.write_frame",
        log_completion=False,
        attributes=lambda self, table, *_a, **_k: {"table": table},
        count_result="rows_written",
    )
    def _insert_frame(
        self,
        table: str,
        df: Any,
        upsert_keys: Sequence[str] | None = None,
    ) -> int:
        """Like :meth:`_insert` but for a polars DataFrame.

        Inserts straight from ``df.iter_rows()`` (plain tuples), skipping the
        per-row dict allocation ``_insert`` does — that dict-building step is
        what dominates wall-clock time at large row counts (see the
        gold_polars module docstring). Callers must ensure the DataFrame has
        no bool/date/datetime columns (cast to Utf8/int first), since this
        path skips ``_encode``.
        """
        if df.is_empty():
            return 0
        cols = df.columns
        collist = ", ".join(cols)
        placeholders = ", ".join(["?"] * len(cols))
        sql = f"INSERT INTO {table} ({collist}) VALUES ({placeholders})"
        if upsert_keys:
            updates = ", ".join(
                f"{c}=excluded.{c}" for c in cols if c not in upsert_keys
            )
            conflict = ", ".join(upsert_keys)
            sql += f" ON CONFLICT({conflict}) DO UPDATE SET {updates}"
        n = df.height
        self.conn.executemany(sql, df.iter_rows())
        if not self._defer_commits:
            self.conn.commit()
        return n

    @timed(
        "warehouse.read",
        log_completion=False,
        attributes=lambda self, table: {"table": table},
        count_result="rows",
    )
    def _read(self, table: str) -> list[dict[str, Any]]:
        cur = self.conn.execute(f"SELECT * FROM {table}")
        return [dict(row) for row in cur.fetchall()]

    @timed("gold.read_latest_subset", log_completion=False, count_result="rows")
    def _read_gold_latest_subset(
        self, *, series_ids: Sequence[str], start_dates=None
    ) -> list[dict[str, Any]]:
        """Read a projected, explicitly bounded slice of materialized Latest."""
        ids = tuple(dict.fromkeys(series_ids))
        if not ids:
            return []
        clause, params = series_predicate(ids, start_dates)
        rows = self.query(
            "SELECT series_id, observation_date, value, realtime_start, "
            "realtime_end, is_missing, revision_number, ingested_at "
            "FROM gold_fred_latest_observation " + clause + " "
            "ORDER BY series_id, observation_date",
            params,
        )
        for row in rows:
            row["is_missing"] = bool(row.get("is_missing"))
        return rows

    def _read_benchmark_as_of(
        self, *, series_ids: Sequence[str], as_of: _dt.date
    ) -> list[dict[str, Any]]:
        """Select captured FRED vintages without inventing revision dates."""
        ids = tuple(dict.fromkeys(series_ids))
        if not ids:
            return []
        placeholders = ", ".join("?" for _ in ids)
        rows = self.query(
            "SELECT source, series_id, observation_date, value, realtime_start, "
            "is_missing, ingested_at FROM silver_fred_observation "
            f"WHERE source = 'fred' AND series_id IN ({placeholders}) "
            "ORDER BY series_id, observation_date, realtime_start",
            ids,
        )
        for row in rows:
            row["is_missing"] = bool(row.get("is_missing"))
        return select_benchmark_vintages(rows, as_of)

    def _gold_latest_inventory(self) -> tuple[list[str], str | None, str | None, int]:
        """Return series IDs, usable date bounds, and the materialized row count."""
        ids = [
            row["series_id"]
            for row in self.query(
                "SELECT DISTINCT series_id FROM gold_fred_latest_observation "
                "ORDER BY series_id"
            )
        ]
        summary = self.query(
            "SELECT "
            "MIN(CASE WHEN COALESCE(is_missing, 0) = 0 THEN observation_date END) "
            "AS min_date, "
            "MAX(CASE WHEN COALESCE(is_missing, 0) = 0 THEN observation_date END) "
            "AS max_date, COUNT(*) AS row_count "
            "FROM gold_fred_latest_observation"
        )[0]
        return (
            ids,
            summary["min_date"],
            summary["max_date"],
            int(summary["row_count"]),
        )

    @timed("gold.read_silver_subset", log_completion=False, count_result="rows")
    def _read_gold_silver_subset(
        self,
        *,
        sources: Sequence[str] = (),
        series_ids: Sequence[str] = (),
        series_id_suffixes: Sequence[str] = (),
        start_dates: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        """Read only the raw Silver rows required by one Gold consumer.

        Gold used to materialize the complete Silver table as ``list[dict]``
        before doing any work. On a production-sized PostgreSQL seed that
        retained tens of millions of rows (and every unused payload/audit
        column) in Python. Raw-Silver Gold engines have narrow, explicit
        inputs, so push those predicates and the column projection into the
        database instead.

        At least one filter is mandatory. This guard makes accidentally
        reintroducing an unbounded Gold read a loud error rather than another
        memory regression.
        """
        source_values = tuple(dict.fromkeys(sources))
        series_values = tuple(dict.fromkeys(series_ids))
        suffix_values = tuple(dict.fromkeys(series_id_suffixes))
        if not source_values and not series_values and not suffix_values:
            raise ValueError(
                "Gold Silver reads must specify sources, series_ids, or suffixes"
            )

        clauses: list[str] = []
        params: list[Any] = []
        if source_values:
            clauses.append(f"source IN ({', '.join('?' for _ in source_values)})")
            params.extend(source_values)
        if series_values:
            predicate, values = series_predicate(series_values, start_dates)
            clauses.append(predicate.removeprefix(" WHERE "))
            params.extend(values)
        if start_dates and (not series_values or set(start_dates) - set(series_values)):
            raise ValueError("Date bounds require explicitly selected series IDs")
        if suffix_values:
            clauses.append(
                "(" + " OR ".join("series_id LIKE ?" for _ in suffix_values) + ")"
            )
            params.extend(f"%:{suffix}" for suffix in suffix_values)

        rows = self.query(
            "SELECT source, series_id, observation_date, realtime_start, "
            "realtime_end, value, is_missing, revision_number "
            "FROM silver_fred_observation WHERE " + " AND ".join(clauses),
            tuple(params),
        )
        for row in rows:
            row["is_missing"] = bool(row.get("is_missing"))
        if hasattr(self, "_gold_silver_rows_read"):
            self._gold_silver_rows_read += len(rows)
        return rows

    def _rebuild_gold_revision_stats(
        self, insert: Any, builder: Any, *, series_ids=None, start_dates=None
    ) -> int:
        """Reference revision-stat rebuild for SQLite.

        PostgreSQL overrides this with a set-based implementation so its full
        Silver history never crosses the client boundary. Keeping this
        reference path makes the shared orchestration and SQLite behavior
        output-compatible.
        """
        clause, params = series_predicate(series_ids, start_dates)
        rows = self.query(
            "SELECT series_id, observation_date, realtime_start, value, "
            "is_missing, revision_number FROM silver_fred_observation" + clause,
            params,
        )
        for row in rows:
            row["is_missing"] = bool(row.get("is_missing"))
        if hasattr(self, "_gold_silver_rows_read"):
            self._gold_silver_rows_read += len(rows)
        delete_series(self, "gold_fred_revision_stats", series_ids, start_dates)
        return insert("gold_fred_revision_stats", builder(rows))

    def _rebuild_ecb_fx_reference_rates(self) -> int:
        """Rebuild the canonical, non-forward-filled ECB FX Gold relation."""
        from fred_pipeline.writer.features import compute_ecb_fx_reference_rates

        rows = self.query(
            """
            SELECT source, series_id, observation_date, realtime_start,
                   value, raw_value, exact_value, is_missing, is_deleted,
                   provider_valid_from, base_currency, quote_currency,
                   observation_event_id
            FROM silver_fred_observation
            WHERE source = 'ecb'
            """
        )
        for row in rows:
            row["is_missing"] = bool(row.get("is_missing"))
            row["is_deleted"] = bool(row.get("is_deleted"))
        self.conn.execute("DELETE FROM gold_ecb_fx_reference_rate")
        return self._insert(
            "gold_ecb_fx_reference_rate", compute_ecb_fx_reference_rates(rows)
        )

    def _rebuild_gold_latest_observation_sql(
        self, *, series_ids=None, start_dates=None
    ) -> int:
        """Rebuild latest-revision observations with a set-based window query."""
        delete_series(self, "gold_fred_latest_observation", series_ids, start_dates)
        clause, params = series_predicate(series_ids, start_dates)
        cur = self.conn.execute(
            f"""
            INSERT INTO gold_fred_latest_observation (
                series_id, observation_date, value, realtime_start, realtime_end,
                is_missing, revision_number, ingested_at
            )
            WITH ranked AS (
                SELECT
                    series_id,
                    observation_date,
                    value,
                    realtime_start,
                    realtime_end,
                    is_missing,
                    revision_number,
                    ingested_at,
                    ROW_NUMBER() OVER (
                        PARTITION BY series_id, observation_date
                        ORDER BY COALESCE(realtime_start, '') DESC, rowid DESC
                    ) AS rn
                FROM silver_fred_observation{clause}
            )
            SELECT
                series_id,
                observation_date,
                value,
                realtime_start,
                realtime_end,
                is_missing,
                revision_number,
                ingested_at
            FROM ranked
            WHERE rn = 1
            ORDER BY series_id, observation_date
            """,
            params,
        )
        return max(cur.rowcount, 0)

    # ---- spec003 Phase 3: incremental Gold checkpoint/watermark helpers --
    #
    # These are the plumbing for restating a Gold table per-entity instead
    # of fully rebuilding it every run. Kept main-thread-only deliberately:
    # _compute_parallel's ThreadPoolExecutor workers never touch self.conn
    # (self.conn.connect() uses the sqlite3 default check_same_thread=True),
    # so any checkpoint I/O must happen before tasks are dispatched or after
    # they return, never inside a dispatched engine.

    def _get_build_watermark(self) -> str:
        """The max silver_fred_observation.ingested_at incorporated as of
        the last successful Gold build. "" (sorts before every real
        timestamp) means no watermark yet -- everything is "touched"."""
        row = self.conn.execute(
            "SELECT max_ingested_at FROM gold_build_watermark WHERE id = 1"
        ).fetchone()
        # Keyed access, not row[0]: sqlite3.Row supports both, but
        # PostgresWarehouse's dict_row-backed cursor only supports the key.
        return (row["max_ingested_at"] or "") if row else ""

    def _set_build_watermark(self, value: str) -> None:
        self.conn.execute(
            "INSERT INTO gold_build_watermark (id, max_ingested_at) VALUES (1, ?) "
            "ON CONFLICT(id) DO UPDATE SET max_ingested_at = excluded.max_ingested_at",
            (value,),
        )

    def _touched_series_since_watermark(
        self, watermark: str
    ) -> tuple[dict[str, str], str]:
        """(``{series_id: earliest touched observation_date}``, new watermark)
        for every series with a row written since ``watermark`` -- one pass
        over silver_fred_observation via ix_silver_obs_ingested_at, not one
        query per series. ``merge_silver``'s conflict_where guard is what
        makes ingested_at only advance on genuine content change (see
        test_merge_silver_leaves_ingested_at_unchanged_on_byte_identical_reupsert),
        without which this would return nearly every series on nearly every
        routine run."""
        rows = self.conn.execute(
            "SELECT series_id, MIN(observation_date) AS min_touched, "
            "MAX(ingested_at) AS max_ingested FROM silver_fred_observation "
            "WHERE ingested_at > ? GROUP BY series_id",
            (watermark,),
        ).fetchall()
        touched = {r["series_id"]: r["min_touched"] for r in rows}
        new_watermark = max(
            (r["max_ingested"] for r in rows if r["max_ingested"]),
            default=watermark,
        )
        return touched, new_watermark

    def _latest_touched_ranges_since_watermark(
        self, watermark: str
    ) -> dict[str, tuple[str, str]]:
        """Current-Latest date ranges whose selected vintage changed this run.

        Call only after ``gold_fred_latest_observation`` has been refreshed.
        Silver changes to a non-current vintage are intentionally absent: they
        cannot alter terminal outputs. Keeping both endpoints lets a bounded
        trailing-window replacement cover multiple revisions in one build.
        """
        rows = self.conn.execute(
            "SELECT series_id, MIN(observation_date) AS min_touched, "
            "MAX(observation_date) AS max_touched "
            "FROM gold_fred_latest_observation WHERE ingested_at > ? "
            "GROUP BY series_id",
            (watermark,),
        ).fetchall()
        return {
            r["series_id"]: (str(r["min_touched"])[:10], str(r["max_touched"])[:10])
            for r in rows
        }

    def last_ingested_at_by_series(self) -> dict[str, str]:
        """``{series_id: MAX(ingested_at)}`` across all of Silver, one pass
        (spec007: due-date gating on extraction). Distinct from
        ``_touched_series_since_watermark`` above, which is scoped to rows
        newer than one global watermark for Gold's own incremental rebuild;
        this has no watermark and no per-run scope. Since byte-identical
        restatements leave Silver unchanged, it records the last changed row,
        not the last successful API check. This keeps due-date semantics the
        same across SQLite, PostgreSQL, and Spark.
        Uses ``ix_silver_obs_sid_ingested`` rather than the watermark
        index above, which isn't shaped for a per-series GROUP BY.
        """
        rows = self.conn.execute(
            "SELECT series_id, MAX(ingested_at) AS max_ingested "
            "FROM silver_fred_observation GROUP BY series_id"
        ).fetchall()
        return {r["series_id"]: r["max_ingested"] for r in rows}

    def _load_checkpoints(
        self, table_name: str, *, entity_keys=None
    ) -> dict[str, dict[str, Any]]:
        """All checkpoint rows for one Gold table, batch-read (not one query
        per entity). ``{entity_key: {"frontier_date", "state", "config_hash"}}``."""
        if entity_keys is not None:
            if not entity_keys:
                return {}
            from fred_pipeline.io.gold_core import batches

            rows = []
            for batch in batches(entity_keys):
                placeholders = ",".join("?" for _ in batch)
                rows.extend(
                    self.conn.execute(
                        "SELECT entity_key, frontier_date, state_json, config_hash "
                        f"FROM gold_incremental_checkpoint WHERE table_name = ? AND entity_key IN ({placeholders})",
                        (table_name, *batch),
                    ).fetchall()
                )
        else:
            rows = self.conn.execute(
                "SELECT entity_key, frontier_date, state_json, config_hash "
                "FROM gold_incremental_checkpoint WHERE table_name = ?",
                (table_name,),
            ).fetchall()
        return {
            r["entity_key"]: {
                "frontier_date": r["frontier_date"],
                "state": json.loads(r["state_json"]),
                "config_hash": r["config_hash"],
            }
            for r in rows
        }

    def _write_checkpoints_batch(
        self,
        table_name: str,
        entries: list[tuple[str, str, dict[str, Any], str]],
    ) -> None:
        """Batch-upsert checkpoints: ``entries`` is a list of
        ``(entity_key, frontier_date, state, config_hash)``. One executemany,
        not one _insert() call per entity."""
        if not entries:
            return
        now = _dt.datetime.now(_dt.timezone.utc).isoformat()
        data = [
            (table_name, entity_key, frontier_date, json.dumps(state), config_hash, now)
            for entity_key, frontier_date, state, config_hash in entries
        ]
        self.conn.executemany(
            "INSERT INTO gold_incremental_checkpoint "
            "(table_name, entity_key, frontier_date, state_json, config_hash, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(table_name, entity_key) DO UPDATE SET "
            "frontier_date=excluded.frontier_date, state_json=excluded.state_json, "
            "config_hash=excluded.config_hash, updated_at=excluded.updated_at",
            data,
        )

    def _clear_checkpoints(self, table_name: str) -> None:
        """Used by `gold --full`: force every entity in this table back
        through a full per-entity recompute on the next incremental build,
        since a stale checkpoint's frontier/state would otherwise silently
        miss whatever the full rebuild just wrote."""
        self.conn.execute(
            "DELETE FROM gold_incremental_checkpoint WHERE table_name = ?",
            (table_name,),
        )

    def _build_curve_spread_daily(
        self,
        latest_by_series: dict[str, list[dict[str, Any]]],
        spreads: list[Any],
        touched: dict[str, str],
        full: bool,
    ) -> None:
        """spec003 Phase 3 first slice: gold_curve_spread_daily restated
        per-spread from a checkpoint instead of a full DELETE+rebuild every
        run -- see resume_curve_spread_daily's docstring for the per-entity
        state this carries. `full=True` (`gold --full`) bypasses this
        entirely: same DELETE-all + full-recompute as every other Gold
        table, and clears this table's checkpoints so the next incremental
        build re-seeds them correctly rather than silently resuming from a
        frontier the full rebuild has already moved past."""
        from fred_pipeline.features import compute_curve_spreads
        from fred_pipeline.terminal_views import (
            RECESSION_SERIES,
            _recession_flags,
            compute_curve_spread_daily,
            resume_curve_spread_daily,
        )

        spread_leg_ids = {s for sd in spreads for s in (sd.long_leg, sd.short_leg)} | {
            RECESSION_SERIES
        }
        all_rows = _select_series(latest_by_series, spread_leg_ids)

        if full:
            self._clear_checkpoints("gold_curve_spread_daily")
            self.conn.execute("DELETE FROM gold_curve_spread_daily")
            self._insert(
                "gold_curve_spread_daily",
                compute_curve_spread_daily(all_rows, spreads),
            )
            return

        checkpoints = self._load_checkpoints("gold_curve_spread_daily")
        flags = _recession_flags(all_rows)
        base_by_spread: dict[str, list[dict[str, Any]]] = {}
        for row in compute_curve_spreads(all_rows, spreads):
            base_by_spread.setdefault(row["spread_name"], []).append(row)

        to_delete: list[str] = []
        new_rows: list[dict[str, Any]] = []
        checkpoint_entries: list[tuple[str, str, dict[str, Any], str]] = []

        for sd in spreads:
            checkpoint = checkpoints.get(sd.name)
            watched = {sd.long_leg, sd.short_leg, RECESSION_SERIES}
            config_hash = hashlib.sha256(
                f"{sd.long_leg}|{sd.short_leg}|{sd.op}".encode()
            ).hexdigest()
            config_changed = (
                checkpoint is not None and checkpoint["config_hash"] != config_hash
            )
            # A never-checkpointed spread (new config entry) and a
            # config-only change (op/legs edited) must still be built even
            # when neither leg shows up in `touched` this run -- `touched`
            # only tracks Silver row changes, not config edits.
            if (
                checkpoint is not None
                and not config_changed
                and not (watched & touched.keys())
            ):
                continue

            rows = sorted(
                base_by_spread.get(sd.name, []), key=lambda r: r["observation_date"]
            )
            if not rows:
                continue  # legs don't currently overlap -- nothing to build yet

            min_touched = min(
                (touched[sid] for sid in watched if sid in touched), default=None
            )
            needs_full = (
                checkpoint is None
                or config_changed
                or min_touched is None
                or min_touched <= checkpoint["frontier_date"]
            )

            if needs_full:
                to_delete.append(sd.name)
                state, out_rows = resume_curve_spread_daily(
                    sd.name, sd.op == "spread", rows, None, flags
                )
            else:
                new_base_rows = [
                    r
                    for r in rows
                    if r["observation_date"] > checkpoint["frontier_date"]
                ]
                if not new_base_rows:
                    continue  # touched, but not past this spread's own frontier
                state, out_rows = resume_curve_spread_daily(
                    sd.name,
                    sd.op == "spread",
                    new_base_rows,
                    checkpoint["state"],
                    flags,
                )

            new_rows.extend(out_rows)
            checkpoint_entries.append(
                (sd.name, rows[-1]["observation_date"], state, config_hash)
            )

        for name in to_delete:
            self.conn.execute(
                "DELETE FROM gold_curve_spread_daily WHERE spread_name = ?", (name,)
            )
        if new_rows:
            self._insert("gold_curve_spread_daily", new_rows)
        self._write_checkpoints_batch("gold_curve_spread_daily", checkpoint_entries)

    def _build_credit_spread_daily(
        self,
        latest_by_series: dict[str, list[dict[str, Any]]],
        credit_cfg: Any,
        touched: dict[str, str],
        full: bool,
    ) -> None:
        """spec003 Phase 3, second table: gold_credit_spread_daily restated
        per-instrument. Simpler than gold_curve_spread_daily's per-spread
        version -- each instrument is driven by exactly one series (no
        long_leg/short_leg pair), so the "watched" set is just that one
        series_id plus RECESSION_SERIES. See resume_credit_spread_daily's
        docstring for the one extra piece of state (the prior value, for
        change_bps) this engine carries beyond the two shared primitives."""
        from fred_pipeline.features import _group_sorted
        from fred_pipeline.terminal_views import (
            RECESSION_SERIES,
            _recession_flags,
            compute_credit_spread_daily,
            resume_credit_spread_daily,
        )

        credit_ids = {cd.series_id for cd in credit_cfg.instruments} | {
            RECESSION_SERIES
        }
        all_rows = _select_series(latest_by_series, credit_ids)

        if full:
            self._clear_checkpoints("gold_credit_spread_daily")
            self.conn.execute("DELETE FROM gold_credit_spread_daily")
            self._insert(
                "gold_credit_spread_daily",
                compute_credit_spread_daily(all_rows, credit_cfg),
            )
            return

        checkpoints = self._load_checkpoints("gold_credit_spread_daily")
        flags = _recession_flags(all_rows)
        by_series = _group_sorted(all_rows)

        to_delete: list[str] = []
        new_rows: list[dict[str, Any]] = []
        checkpoint_entries: list[tuple[str, str, dict[str, Any], str]] = []

        for cd in credit_cfg.instruments:
            checkpoint = checkpoints.get(cd.instrument)
            watched = {cd.series_id, RECESSION_SERIES}
            config_hash = hashlib.sha256(
                f"{cd.series_id}|{cd.category}|{credit_cfg.stress_percentile}".encode()
            ).hexdigest()
            config_changed = (
                checkpoint is not None and checkpoint["config_hash"] != config_hash
            )
            if (
                checkpoint is not None
                and not config_changed
                and not (watched & touched.keys())
            ):
                continue

            points = by_series.get(cd.series_id, [])
            if not points:
                continue  # series not ingested yet -- nothing to build

            min_touched = min(
                (touched[sid] for sid in watched if sid in touched), default=None
            )
            # _group_sorted (unlike compute_curve_spreads) keeps observation
            # dates as date objects, not ISO strings, so the checkpoint's
            # stored frontier_date (always a string) is what needs comparing
            # against .isoformat(), not the other way around.
            frontier_date = checkpoint["frontier_date"] if checkpoint else None
            needs_full = (
                checkpoint is None
                or config_changed
                or min_touched is None
                or min_touched <= frontier_date
            )

            if needs_full:
                to_delete.append(cd.instrument)
                state, out_rows = resume_credit_spread_daily(
                    cd.instrument,
                    cd.series_id,
                    cd.category,
                    credit_cfg.stress_percentile,
                    points,
                    None,
                    flags,
                )
            else:
                new_points = [
                    (d, v) for d, v in points if d.isoformat() > frontier_date
                ]
                if not new_points:
                    continue
                state, out_rows = resume_credit_spread_daily(
                    cd.instrument,
                    cd.series_id,
                    cd.category,
                    credit_cfg.stress_percentile,
                    new_points,
                    checkpoint["state"],
                    flags,
                )

            new_rows.extend(out_rows)
            checkpoint_entries.append(
                (cd.instrument, points[-1][0].isoformat(), state, config_hash)
            )

        for name in to_delete:
            self.conn.execute(
                "DELETE FROM gold_credit_spread_daily WHERE instrument = ?", (name,)
            )
        if new_rows:
            self._insert("gold_credit_spread_daily", new_rows)
        self._write_checkpoints_batch("gold_credit_spread_daily", checkpoint_entries)

    def _build_funding_tape_daily(
        self,
        latest_by_series: dict[str, list[dict[str, Any]]],
        funding_cfg: Any,
        touched: dict[str, str],
        full: bool,
    ) -> None:
        """spec003 Phase 3, third table: gold_funding_tape_daily restated
        per-entity, where an entity is either a raw metric (one series) or a
        spread (long_leg - short_leg, pre-differenced on common dates) --
        both write the identical row shape through the same shared
        resumable engine, resume_funding_tape_entry.
        gold_funding_stress_daily is built separately
        (_build_funding_stress_daily) and always fully recomputed -- see
        that method's docstring for why."""
        from fred_pipeline.features import _group_sorted
        from fred_pipeline.terminal_views import (
            compute_funding_features,
            resume_funding_tape_entry,
        )

        funding_ids = {m.series_id for m in funding_cfg.metrics} | {
            s for sp in funding_cfg.spreads for s in (sp.long_leg, sp.short_leg)
        }
        all_rows = _select_series(latest_by_series, funding_ids)

        if full:
            self._clear_checkpoints("gold_funding_tape_daily")
            self.conn.execute("DELETE FROM gold_funding_tape_daily")
            self._insert(
                "gold_funding_tape_daily",
                compute_funding_features(all_rows, funding_cfg)["tape"],
            )
            return

        checkpoints = self._load_checkpoints("gold_funding_tape_daily")
        by_series = _group_sorted(all_rows)

        to_delete: list[str] = []
        new_rows: list[dict[str, Any]] = []
        checkpoint_entries: list[tuple[str, str, dict[str, Any], str]] = []

        for m in funding_cfg.metrics:
            checkpoint = checkpoints.get(m.name)
            watched = {m.series_id}
            config_hash = hashlib.sha256(
                f"{m.series_id}|{m.metric_type}".encode()
            ).hexdigest()
            config_changed = (
                checkpoint is not None and checkpoint["config_hash"] != config_hash
            )
            if (
                checkpoint is not None
                and not config_changed
                and not (watched & touched.keys())
            ):
                continue

            points = by_series.get(m.series_id, [])
            if not points:
                continue

            min_touched = touched.get(m.series_id)
            frontier_date = checkpoint["frontier_date"] if checkpoint else None
            needs_full = (
                checkpoint is None
                or config_changed
                or min_touched is None
                or min_touched <= frontier_date
            )
            if needs_full:
                to_delete.append(m.name)
                state, out_rows = resume_funding_tape_entry(
                    m.name, m.metric_type, points, None
                )
            else:
                new_points = [
                    (d, v) for d, v in points if d.isoformat() > frontier_date
                ]
                if not new_points:
                    continue
                state, out_rows = resume_funding_tape_entry(
                    m.name, m.metric_type, new_points, checkpoint["state"]
                )

            new_rows.extend(out_rows)
            checkpoint_entries.append(
                (m.name, points[-1][0].isoformat(), state, config_hash)
            )

        for sp in funding_cfg.spreads:
            checkpoint = checkpoints.get(sp.name)
            watched = {sp.long_leg, sp.short_leg}
            config_hash = hashlib.sha256(
                f"{sp.long_leg}|{sp.short_leg}".encode()
            ).hexdigest()
            config_changed = (
                checkpoint is not None and checkpoint["config_hash"] != config_hash
            )
            if (
                checkpoint is not None
                and not config_changed
                and not (watched & touched.keys())
            ):
                continue

            long_s = by_series.get(sp.long_leg, [])
            short_map = dict(by_series.get(sp.short_leg, []))
            points = [(d, v - short_map[d]) for d, v in long_s if d in short_map]
            if not points:
                continue

            min_touched = min(
                (touched[sid] for sid in watched if sid in touched), default=None
            )
            frontier_date = checkpoint["frontier_date"] if checkpoint else None
            needs_full = (
                checkpoint is None
                or config_changed
                or min_touched is None
                or min_touched <= frontier_date
            )
            if needs_full:
                to_delete.append(sp.name)
                state, out_rows = resume_funding_tape_entry(
                    sp.name, "spread", points, None
                )
            else:
                new_points = [
                    (d, v) for d, v in points if d.isoformat() > frontier_date
                ]
                if not new_points:
                    continue
                state, out_rows = resume_funding_tape_entry(
                    sp.name, "spread", new_points, checkpoint["state"]
                )

            new_rows.extend(out_rows)
            checkpoint_entries.append(
                (sp.name, points[-1][0].isoformat(), state, config_hash)
            )

        for name in to_delete:
            self.conn.execute(
                "DELETE FROM gold_funding_tape_daily WHERE metric_name = ?", (name,)
            )
        if new_rows:
            self._insert("gold_funding_tape_daily", new_rows)
        self._write_checkpoints_batch("gold_funding_tape_daily", checkpoint_entries)

    def _build_funding_stress_daily(self, funding_cfg: Any) -> list[dict[str, Any]]:
        """spec003 Phase 3: always a full recompute, never checkpointed.
        gold_funding_stress_daily is a cross-sectional composite -- one row
        per date where EVERY configured stress-component spread has a
        value, weighted by their expanding z-scores -- so a single touched
        spread can change which historical dates qualify, not just extend
        the series forward. That breaks the per-entity append/backfill
        split the other incremental tables rely on. It's also small
        (bounded by trading days, not by the Silver universe) and cheap
        regardless, so there's no real cost to always recomputing it --
        reading gold_funding_tape_daily's now-current rows back (already
        rebuilt by _build_funding_tape_daily above) rather than
        re-deriving from Silver."""
        from fred_pipeline.terminal_views import STRESS_Z_SCALE, _stress_bucket

        if not funding_cfg.stress_components:
            self.conn.execute("DELETE FROM gold_funding_stress_daily")
            return []

        spread_names = [c.spread for c in funding_cfg.stress_components]
        placeholders = ", ".join("?" * len(spread_names))
        rows = self.conn.execute(
            f"SELECT metric_name, observation_date, zscore FROM "
            f"gold_funding_tape_daily WHERE metric_name IN ({placeholders})",
            spread_names,
        ).fetchall()
        spread_z: dict[str, dict[str, float | None]] = {}
        for r in rows:
            spread_z.setdefault(r["metric_name"], {})[r["observation_date"]] = r[
                "zscore"
            ]

        stress: list[dict[str, Any]] = []
        if all(name in spread_z for name in spread_names):
            common = set.intersection(*(set(spread_z[n]) for n in spread_names))
            total_w = sum(c.weight for c in funding_cfg.stress_components)
            for d in sorted(common):
                composite = (
                    sum(
                        c.weight * (spread_z[c.spread][d] or 0.0)
                        for c in funding_cfg.stress_components
                    )
                    / total_w
                )
                score = min(100.0, max(0.0, 50.0 + STRESS_Z_SCALE * composite))
                stress.append(
                    {
                        "observation_date": d,
                        "composite_z": composite,
                        "stress_score": score,
                        "stress_bucket": _stress_bucket(score),
                        "n_components": len(funding_cfg.stress_components),
                    }
                )

        self.conn.execute("DELETE FROM gold_funding_stress_daily")
        self._insert("gold_funding_stress_daily", stress)
        return stress

    def _build_series_correlation(
        self,
        latest_by_series: dict[str, list[dict[str, Any]]],
        stats_cfg: Any,
        touched: dict[str, str],
        full: bool,
    ) -> None:
        """spec003 Phase 3, fifth table: gold_series_correlation restated
        per-pair. See resume_series_correlation's docstring for why rolling
        windows are reconstructed via a prefix-sum-snapshot ring buffer
        rather than a raw-value one -- bit-for-bit parity with a full
        recompute, not just the same correlation value.

        `load_stats_config`'s own loader already rejects a duplicate
        (series_a, series_b) pair (in either order), so that tuple is a safe
        unique entity key -- no separate `name` field exists on
        StatsPairDef the way spreads/instruments have one."""
        from fred_pipeline.features import _group_sorted
        from fred_pipeline.regime_stats import (
            _aligned,
            compute_series_correlation,
            resume_series_correlation,
        )

        stats_ids = {s for p in stats_cfg.pairs for s in (p.series_a, p.series_b)}
        all_rows = _select_series(latest_by_series, stats_ids)

        if full:
            self._clear_checkpoints("gold_series_correlation")
            self.conn.execute("DELETE FROM gold_series_correlation")
            self._insert(
                "gold_series_correlation",
                compute_series_correlation(all_rows, stats_cfg),
            )
            return

        checkpoints = self._load_checkpoints("gold_series_correlation")
        by_series = _group_sorted(all_rows)

        to_delete: list[tuple[str, str]] = []
        new_rows: list[dict[str, Any]] = []
        checkpoint_entries: list[tuple[str, str, dict[str, Any], str]] = []

        for pair in stats_cfg.pairs:
            entity_key = f"{pair.series_a}|{pair.series_b}"
            checkpoint = checkpoints.get(entity_key)
            watched = {pair.series_a, pair.series_b}
            config_hash = hashlib.sha256(
                f"{pair.series_a}|{pair.series_b}|{pair.transform_a}|"
                f"{pair.transform_b}|{stats_cfg.windows}".encode()
            ).hexdigest()
            config_changed = (
                checkpoint is not None and checkpoint["config_hash"] != config_hash
            )
            if (
                checkpoint is not None
                and not config_changed
                and not (watched & touched.keys())
            ):
                continue

            dates, xs, ys = _aligned(by_series, pair)
            if not dates:
                continue
            triples = list(zip(dates, xs, ys))

            min_touched = min(
                (touched[sid] for sid in watched if sid in touched), default=None
            )
            frontier_date = checkpoint["frontier_date"] if checkpoint else None
            needs_full = (
                checkpoint is None
                or config_changed
                or min_touched is None
                or min_touched <= frontier_date
            )
            if needs_full:
                to_delete.append((pair.series_a, pair.series_b))
                state, out_rows = resume_series_correlation(
                    pair.series_a,
                    pair.series_b,
                    pair.transform_a,
                    pair.transform_b,
                    triples,
                    None,
                    stats_cfg.windows,
                )
            else:
                new_triples = [
                    (d, x, y) for d, x, y in triples if d.isoformat() > frontier_date
                ]
                if not new_triples:
                    continue
                state, out_rows = resume_series_correlation(
                    pair.series_a,
                    pair.series_b,
                    pair.transform_a,
                    pair.transform_b,
                    new_triples,
                    checkpoint["state"],
                    stats_cfg.windows,
                )

            new_rows.extend(out_rows)
            checkpoint_entries.append(
                (entity_key, triples[-1][0].isoformat(), state, config_hash)
            )

        for series_a, series_b in to_delete:
            self.conn.execute(
                "DELETE FROM gold_series_correlation "
                "WHERE series_a = ? AND series_b = ?",
                (series_a, series_b),
            )
        if new_rows:
            self._insert("gold_series_correlation", new_rows)
        self._write_checkpoints_batch("gold_series_correlation", checkpoint_entries)

    def _build_equity_total_return_index(
        self,
        tiingo_rows: list[dict[str, Any]],
        touched: dict[str, str],
        full: bool,
    ) -> None:
        """Incrementally rebuild the Tiingo total-return index per ticker."""
        from fred_pipeline.writer.equity_views import (
            compute_equity_total_return_index,
            resume_equity_total_return_index,
        )

        table_name = "gold_equity_total_return_index"
        checkpoint_table = table_name
        from fred_pipeline.io.gold_dependencies import TRI_CONFIG_HASH
        from fred_pipeline.io.gold_core import batches

        config_hash = TRI_CONFIG_HASH

        if full:
            self._clear_checkpoints(checkpoint_table)
            self.conn.execute(f"DELETE FROM {table_name}")
            self._insert(table_name, compute_equity_total_return_index(tiingo_rows))
            return

        rows_by_ticker: dict[str, list[dict[str, Any]]] = {}
        watched_fields = {"close", "divCash", "splitFactor"}
        for row in tiingo_rows:
            ticker, separator, field = row.get("series_id", "").partition(":")
            if separator and field in watched_fields:
                rows_by_ticker.setdefault(ticker, []).append(row)

        checkpoints = self._load_checkpoints(checkpoint_table)
        tickers = sorted(set(rows_by_ticker) | set(checkpoints))
        to_delete: list[str] = []
        new_rows: list[dict[str, Any]] = []
        checkpoint_entries: list[tuple[str, str, dict[str, Any], str]] = []

        for ticker in tickers:
            rows = rows_by_ticker.get(ticker, [])
            checkpoint = checkpoints.get(ticker)
            watched = {f"{ticker}:{field}" for field in watched_fields}
            config_changed = (
                checkpoint is not None and checkpoint["config_hash"] != config_hash
            )
            min_touched = min(
                (touched[series_id] for series_id in watched if series_id in touched),
                default=None,
            )

            if checkpoint is not None and not config_changed and min_touched is None:
                continue

            if not rows:
                if checkpoint is not None:
                    to_delete.append(ticker)
                    self.conn.execute(
                        "DELETE FROM gold_incremental_checkpoint "
                        "WHERE table_name = ? AND entity_key = ?",
                        (checkpoint_table, ticker),
                    )
                continue

            frontier = checkpoint["frontier_date"] if checkpoint else None
            needs_full = (
                checkpoint is None
                or config_changed
                or min_touched is None
                or min_touched <= frontier
            )
            if needs_full:
                to_delete.append(ticker)
                engine_checkpoints: dict[str, dict[str, Any]] = {}
            else:
                engine_checkpoints = {
                    ticker: {
                        **checkpoint["state"],
                        "frontier_date": checkpoint["frontier_date"],
                    }
                }

            updated, out_rows = resume_equity_total_return_index(
                rows, engine_checkpoints
            )
            new_rows.extend(out_rows)
            state = updated.get(ticker)
            if state is not None:
                checkpoint_entries.append(
                    (
                        ticker,
                        state["frontier_date"],
                        {
                            key: value
                            for key, value in state.items()
                            if key != "frontier_date"
                        },
                        config_hash,
                    )
                )

        # These outputs intentionally have no ticker index. One delete per
        # rebuilt entity repeatedly scans the entire historical table.
        for batch in batches(to_delete):
            placeholders = ",".join("?" for _ in batch)
            self.conn.execute(
                f"DELETE FROM {table_name} WHERE ticker IN ({placeholders})",
                tuple(batch),
            )
        if new_rows:
            self._insert(table_name, new_rows)
        self._write_checkpoints_batch(checkpoint_table, checkpoint_entries)

    # ---- Warehouse surface ---------------------------------------------

    def sync_meta(self, manifests: Iterable[Manifest]) -> dict[str, int]:
        rows = build_meta_rows(list(manifests))
        counts = {}
        counts["fred_series"] = self._insert(
            "meta_fred_series", rows["fred_series"], upsert_keys=["series_id"]
        )
        counts["fred_manifest"] = self._insert(
            "meta_fred_manifest", rows["fred_manifest"], upsert_keys=["manifest_name"]
        )
        counts["fred_series_manifest_map"] = self._insert(
            "meta_fred_series_manifest_map",
            rows["fred_series_manifest_map"],
            upsert_keys=["series_id", "manifest_name"],
        )
        return counts

    def restate_start(self, series_id: str, n: int) -> str | None:
        """Earliest observation_date among the N most recent for this series.

        Returns ``None`` when the series has no rows yet (→ full load).
        """
        cur = self.conn.execute(
            """
            SELECT MIN(observation_date) FROM (
                SELECT DISTINCT observation_date FROM silver_fred_observation
                WHERE series_id = ?
                ORDER BY observation_date DESC
                LIMIT ?
            )
            """,
            (series_id, int(n)),
        )
        row = cur.fetchone()
        return row[0] if row else None

    @timed("bronze.write", log_completion=False, count_result="rows_written")
    def write_bronze(self, rows: list[dict[str, Any]]) -> int:
        return self._insert("bronze_fred_api_response", rows)

    def read_bronze(self, series_ids: list[str] | None = None) -> list[dict[str, Any]]:
        sql = (
            "SELECT source, series_id, response_payload, run_id, ingested_at "
            "FROM bronze_fred_api_response"
        )
        params: tuple = ()
        if series_ids:
            placeholders = ", ".join("?" * len(series_ids))
            sql += f" WHERE series_id IN ({placeholders})"
            params = tuple(series_ids)
        sql += " ORDER BY ingested_at"
        return self.query(sql, params)

    @timed("silver.merge", log_completion=False, count_result="rows_written")
    def merge_silver(self, rows: list[dict[str, Any]]) -> int:
        """Merge compact current state and append changed observed states.

        A byte-identical retry does neither update compact Silver nor create a
        second history event. A correction that later reverts (A -> B -> A)
        changes relative to the immediately current state twice, so all three
        observed states remain queryable in the immutable ledger.
        """
        from fred_pipeline.data.observation_history import (
            observation_event,
            with_observation_event,
        )

        prepared = [with_observation_event(row) for row in rows]
        current_hashes: dict[tuple[str, str, str, str], Any] = {}
        for source, series_id in {
            (str(row.get("source") or "fred"), str(row.get("series_id") or ""))
            for row in prepared
        }:
            for current in self.conn.execute(
                """
                SELECT observation_date, realtime_start, row_hash
                FROM silver_fred_observation
                WHERE source = ? AND series_id = ?
                """,
                (source, series_id),
            ):
                current_hashes[(source, series_id, current[0], current[1] or "")] = (
                    current[2]
                )
        changed: list[dict[str, Any]] = []
        for row in prepared:
            natural_key = (
                str(row.get("source") or "fred"),
                str(row.get("series_id") or ""),
                str(row.get("observation_date") or ""),
                str(row.get("realtime_start") or ""),
            )
            if current_hashes.get(natural_key) != row.get("row_hash"):
                changed.append(observation_event(row))
        if changed:
            self._insert(
                "silver_fred_observation_history",
                changed,
                upsert_keys=["observation_event_id"],
                conflict_where="0",
            )
        return self._insert(
            "silver_fred_observation",
            prepared,
            upsert_keys=["source", "series_id", "observation_date", "realtime_start"],
            conflict_where=(
                "excluded.row_hash IS NOT silver_fred_observation.row_hash"
            ),
        )

    def build_gold(
        self, full: bool = False, *, benchmark_as_of: _dt.date | None = None
    ) -> dict[str, str]:
        cutoff = benchmark_as_of_date(benchmark_as_of)
        self.conn.execute("BEGIN")
        self._defer_commits = True
        try:
            result = self._build_gold_inner(full=full, benchmark_as_of=cutoff)
        except BaseException:
            self.conn.rollback()
            raise
        else:
            with span("warehouse.commit"):
                self.conn.commit()
            return result
        finally:
            self._defer_commits = False

    def _build_gold_inner(
        self, full: bool = False, *, benchmark_as_of: _dt.date | None = None
    ) -> dict[str, str]:
        benchmark_as_of = benchmark_as_of_date(benchmark_as_of)
        from fred_pipeline.io.gold_core import (
            batches,
            finish_refresh,
            plan_refresh,
            refresh_features,
        )

        (
            mode,
            build_daily_matrix,
            build_transforms,
            build_spreads,
            build_revision_stats,
        ) = _gold_feature_impls()
        core_plan = plan_refresh(self, full=full, mode=mode)
        touched, new_watermark = core_plan.touched, core_plan.watermark
        self._gold_silver_rows_read = 0
        if core_plan.full:
            _stage_timed("latest_observation_sql")(
                self._rebuild_gold_latest_observation_sql
            )()
        else:
            for batch in batches(core_plan.series_ids):
                _stage_timed("latest_observation_sql")(
                    self._rebuild_gold_latest_observation_sql
                )(series_ids=batch, start_dates=core_plan.touched)

        # daily forward-filled feature matrix; quant transforms (mom/yoy/diff/
        # zscore); curve spreads; revision-magnitude stats. Prefers the
        # polars-accelerated versions (output-identical, see gold_polars
        # module docstring) when available, inserting straight from the
        # DataFrame to skip Python dict overhead.
        insert = self._insert_frame if mode == "polars" else self._insert

        # Downstream models only consume a curated subset of transforms. Load
        # that config before the all-series z-score build so Polars mode can
        # retain just those rows instead of converting the complete 20M+ row
        # frame into a second Python list[dict].
        from fred_pipeline.ml_features import load_ml_feature_config

        ml_cfg = None
        try:
            ml_cfg = load_ml_feature_config()
        except (OSError, ValueError) as exc:
            log.warning("Using default ML feature config: %s", exc)
        retained_transform_ids = {"UNRATE", "INDPRO"}
        if ml_cfg is not None:
            retained_transform_ids.update(fd.series_id for fd in ml_cfg.features)

        bounded_latest = getattr(self, "_bounded_gold_memory", False)
        cached_inventory = (
            core_plan.previous.get("inventory")
            if not core_plan.full and not core_plan.touched
            else None
        )
        inventory = _stage_timed("latest_inventory")(
            lambda: cached_inventory or self._gold_latest_inventory()
        )()
        latest_series_ids, latest_min_date, latest_max_date, latest_row_count = (
            inventory
        )
        if bounded_latest:
            latest = []
            latest_by_series = {}
        else:
            latest = self._read("gold_fred_latest_observation")
            for row in latest:
                row["is_missing"] = bool(row.get("is_missing"))
            latest_by_series = _stage_timed("index_latest_by_series")(_index_by_series)(
                latest
            )

        refresh_features(
            self,
            core_plan,
            mode=mode,
            builders=(build_daily_matrix, build_transforms),
            series_ids=latest_series_ids,
            max_date=latest_max_date,
        )
        core_plan.state["inventory"] = list(inventory)
        # Read stored curated transforms even if their series was unchanged.
        # Python fallback historically exposes the complete transform input.
        if mode == "python" and not bounded_latest:
            feature_transform_rows = self._read("gold_fred_feature_transforms")
        else:
            ids = sorted(retained_transform_ids)
            placeholders = ",".join("?" for _ in ids)
            feature_transform_rows = self.query(
                "SELECT * FROM gold_fred_feature_transforms "
                f"WHERE series_id IN ({placeholders}) ORDER BY series_id, observation_date",
                tuple(ids),
            )

        from fred_pipeline.spread_config import load_spread_defs

        spreads = load_spread_defs()
        spread_leg_ids = {
            series_id
            for spread in spreads
            for series_id in (spread.long_leg, spread.short_leg)
        }
        curve_spread_latest = (
            self._read_gold_latest_subset(series_ids=sorted(spread_leg_ids))
            if bounded_latest
            else latest
        )
        self.conn.execute("DELETE FROM gold_fred_curve_spread")
        insert(
            "gold_fred_curve_spread",
            _stage_timed("curve_spread")(build_spreads)(curve_spread_latest, spreads),
        )
        if bounded_latest:
            del curve_spread_latest

        # cross-series features (frequency-aware, N-leg): a small output, so use
        # the pure-Python reference directly (same function the Spark path reuses).
        from fred_pipeline.features import (
            compute_cross_series_features,
            compute_cross_series_features_pit,
            compute_source_reconciliation,
        )
        from fred_pipeline.cross_series_config import load_cross_series_defs

        cross_series_defs = load_cross_series_defs()

        cross_series_ids = sorted(
            {series_id for item in cross_series_defs for series_id, _ in item.legs}
        )
        cross_series_latest = (
            self._read_gold_latest_subset(series_ids=cross_series_ids)
            if bounded_latest
            else latest
        )

        self.conn.execute("DELETE FROM gold_fred_cross_series_feature")
        self._insert(
            "gold_fred_cross_series_feature",
            _stage_timed("cross_series_feature")(compute_cross_series_features)(
                cross_series_latest, cross_series_defs
            ),
        )
        # Point-in-time (as-first-reported) variant: leak-free, reads raw Silver
        # vintages for the configured legs, not every Silver series.
        pit_series_ids = cross_series_ids
        pit_silver = (
            _stage_timed("read_silver_cross_series_pit")(self._read_gold_silver_subset)(
                series_ids=pit_series_ids
            )
            if pit_series_ids
            else []
        )
        self.conn.execute("DELETE FROM gold_fred_cross_series_feature_pit")
        self._insert(
            "gold_fred_cross_series_feature_pit",
            _stage_timed("cross_series_feature_pit")(compute_cross_series_features_pit)(
                pit_silver, cross_series_defs
            ),
        )
        del pit_silver
        if bounded_latest:
            del cross_series_latest

        from fred_pipeline.reconciliation_config import load_reconciliation_defs

        reconciliation_defs = load_reconciliation_defs()
        reconciliation_ids = sorted(
            {
                series_id
                for item in reconciliation_defs
                for series_id in (item.series_a, item.series_b)
            }
        )
        reconciliation_latest = (
            self._read_gold_latest_subset(series_ids=reconciliation_ids)
            if bounded_latest
            else latest
        )
        self.conn.execute("DELETE FROM gold_fred_source_reconciliation")
        self._insert(
            "gold_fred_source_reconciliation",
            _stage_timed("source_reconciliation")(compute_source_reconciliation)(
                reconciliation_latest, reconciliation_defs
            ),
        )
        if bounded_latest:
            del reconciliation_latest

        # SEC company financials: standardize raw XBRL tags into canonical line
        # items, then derived ratios (reads raw Silver for source='sec' rows).
        from fred_pipeline.sec_standardization import (
            compute_sec_ratios,
            standardize_sec_statements,
        )

        sec_silver = _stage_timed("read_silver_sec")(self._read_gold_silver_subset)(
            sources=("sec",)
        )
        fundamentals = _stage_timed("sec_standardize")(standardize_sec_statements)(
            sec_silver
        )
        del sec_silver
        self.conn.execute("DELETE FROM gold_fred_company_fundamentals")
        self._insert("gold_fred_company_fundamentals", fundamentals)
        self.conn.execute("DELETE FROM gold_fred_company_ratios")
        self._insert(
            "gold_fred_company_ratios",
            _stage_timed("sec_ratios")(compute_sec_ratios)(fundamentals),
        )

        # revision stats read raw Silver (every vintage), not latest-revision
        # rows — they exist to measure how much observations get revised.
        if core_plan.full:
            _stage_timed("revision_stats")(self._rebuild_gold_revision_stats)(
                insert, build_revision_stats
            )
        else:
            for batch in batches(core_plan.series_ids):
                _stage_timed("revision_stats")(self._rebuild_gold_revision_stats)(
                    insert,
                    build_revision_stats,
                    series_ids=batch,
                    start_dates=core_plan.touched,
                )
        _stage_timed("ecb_fx_reference_rates")(self._rebuild_ecb_fx_reference_rates)()

        # Market-terminal analytical views (docs/market_terminal_gold_views.md):
        # dimensions, the ECON macro dashboard, and the Treasury Curve Lab.
        # All pure-Python engines shared verbatim with the Spark backend.
        from fred_pipeline.terminal_views import (
            RECESSION_SERIES,
            build_dim_series,
            compute_benchmark_rate_board,
            compute_credit_spread_rolling,
            compute_curve_spread_rolling,
            compute_curve_spread_rolling_affected,
            compute_fomc_probability,
            compute_inflation_explorer,
            compute_macro_dashboard,
            compute_spread_inversion_episodes,
            compute_treasury_curve,
            compute_treasury_curve_rolling,
            compute_treasury_curve_rolling_affected,
        )

        meta_rows = self.query(
            "SELECT series_id, title, frequency, units FROM meta_fred_series"
        )
        self.conn.execute("DELETE FROM gold_dim_series")
        self._insert("gold_dim_series", build_dim_series(meta_rows=meta_rows))

        # Independent pure-Python Gold engines can compute in parallel; writes
        # remain serial below because SQLite has a single writer.
        # spec003 Phase 3: load each engine's own config up front (the same
        # loaders each engine falls back to via cfg=None) so we can compute
        # its curated series-id set and hand it an already-filtered subset
        # via `_select_series()` instead of the full `latest` list -- see the
        # comment above `latest_by_series` for why. Passing the loaded cfg
        # through also means each engine no longer reloads/reparses its own
        # config from disk 18 times.
        from fred_pipeline.catalog_config import load_series_catalog
        from fred_pipeline.curve_config import load_curve_defs
        from fred_pipeline.global_config import load_global_config
        from fred_pipeline.global_views import (
            compute_global_inflation,
            compute_global_policy_rates,
            powerbi_catalog_rows,
        )
        from fred_pipeline.gold_config.fomc_config import load_fomc_config
        from fred_pipeline.inflation_config import load_inflation_items
        from fred_pipeline.rates_complex_config import (
            load_benchmark_board,
            load_credit_config,
            load_funding_config,
        )
        from fred_pipeline.gold_config.mmkt_config import load_mmkt_config
        from fred_pipeline.writer.mmkt_views import compute_mmkt_rate_snapshot
        from fred_pipeline.regime_stats import (
            compute_macro_regime,
            compute_series_lead_lag,
            compute_series_structural_breaks,
        )
        from fred_pipeline.regime_stats_config import (
            load_regime_config,
            load_stats_config,
        )

        catalog = load_series_catalog()
        tenors = load_curve_defs()
        board = load_benchmark_board()
        funding_cfg = load_funding_config()
        mmkt_cfg = load_mmkt_config()
        mmkt_ids = {instrument.series_id for instrument in mmkt_cfg.instruments}
        credit_cfg = load_credit_config()
        infl_items = list(load_inflation_items())
        fomc_cfg = load_fomc_config()
        regime_cfg = load_regime_config()
        stats_cfg = load_stats_config()
        global_cfg = load_global_config()

        # After materialized Latest selects current vintages, retain the exact
        # source date range for each changed curve/spread input. Rolling rows
        # are replaced only for that entity's affected suffix, rather than
        # rewriting the complete multi-entity table.
        latest_touched_ranges = (
            self._latest_touched_ranges_since_watermark(core_plan.previous_watermark)
            if not core_plan.full and core_plan.touched
            else {}
        )
        treasury_rolling_ranges = {
            tenor.series_id: latest_touched_ranges[tenor.series_id]
            for tenor in tenors
            if tenor.series_id in latest_touched_ranges
        }
        curve_spread_rolling_ranges = {}
        for spread in spreads:
            leg_ranges = [
                latest_touched_ranges[series_id]
                for series_id in (spread.long_leg, spread.short_leg)
                if series_id in latest_touched_ranges
            ]
            if leg_ranges:
                curve_spread_rolling_ranges[spread.name] = (
                    min(bounds[0] for bounds in leg_ranges),
                    max(bounds[1] for bounds in leg_ranges),
                )
        affected_spreads = [
            spread for spread in spreads if spread.name in curve_spread_rolling_ranges
        ]

        dashboard_ids = {e.series_id for e in catalog}
        curve_ids = {t.series_id for t in tenors} | {RECESSION_SERIES}
        spread_leg_ids = {s for sd in spreads for s in (sd.long_leg, sd.short_leg)} | {
            RECESSION_SERIES
        }
        board_ids = {rd.series_id for rd in board.rates} | {
            rd.benchmark for rd in board.rates if rd.benchmark
        }
        benchmark_rows = self._read_benchmark_as_of(
            series_ids=sorted(board_ids), as_of=benchmark_as_of
        )
        credit_ids = {cd.series_id for cd in credit_cfg.instruments} | {
            RECESSION_SERIES
        }
        inflation_ids = {i.series_id for i in infl_items}
        regime_ids = {i.series_id for p in regime_cfg.pillars for i in p.inputs}
        stats_ids = {s for p in stats_cfg.pairs for s in (p.series_a, p.series_b)}
        fomc_ids: set[str] = set()
        if fomc_cfg is not None:
            fomc_ids = {t.series_id for t in fomc_cfg.tenors} | {
                fomc_cfg.target_low_series,
                fomc_cfg.target_high_series,
                fomc_cfg.effective_rate_series,
            }
        global_ids = {d.series_id for d in global_cfg.inflation} | {
            d.series_id for d in global_cfg.policy_rates
        }

        if bounded_latest:
            terminal_ids = set().union(
                dashboard_ids,
                curve_ids,
                spread_leg_ids,
                board_ids,
                mmkt_ids,
                credit_ids,
                inflation_ids,
                regime_ids,
                stats_ids,
                fomc_ids,
                global_ids,
            )
            latest = _stage_timed("read_latest_curated")(self._read_gold_latest_subset)(
                series_ids=sorted(terminal_ids)
            )
            latest_by_series = _stage_timed("index_latest_by_series")(_index_by_series)(
                latest
            )

        obs_dates = (
            [latest_min_date, latest_max_date]
            if bounded_latest and latest_min_date and latest_max_date
            else [
                r["observation_date"]
                for r in latest
                if not r["is_missing"] and r.get("observation_date")
            ]
        )
        usrec = latest_by_series.get(RECESSION_SERIES, [])
        from fred_pipeline.io.gold_calendars import refresh_calendars

        refresh_calendars(
            self,
            min(obs_dates) if obs_dates else None,
            max(obs_dates) if obs_dates else None,
            usrec,
            full=full,
        )

        # spec003 Phase 2: each entry individually _stage_timed so a
        # per-function breakdown is available (see the module-level comment
        # near _STAGE_TIMING_ENABLED) -- comparing the sum of these against
        # the "compute_parallel_total" wrap below tells us whether the
        # ThreadPoolExecutor is buying real overlap on this CPU-bound pure
        # Python work or whether the GIL is serializing it anyway.
        computed = _stage_timed("compute_parallel_total")(_compute_parallel)(
            {
                "dashboard": _stage_timed("pf.dashboard")(
                    lambda: compute_macro_dashboard(
                        _select_series(latest_by_series, dashboard_ids), catalog
                    )
                ),
                "curve": _stage_timed("pf.curve")(
                    lambda: compute_treasury_curve(
                        _select_series(latest_by_series, curve_ids), tenors
                    )
                ),
                "spread_inversion_episode": _stage_timed("pf.spread_inversion_episode")(
                    lambda: compute_spread_inversion_episodes(
                        _select_series(latest_by_series, spread_leg_ids), spreads
                    )
                ),
                "benchmark_rate_board": _stage_timed("pf.benchmark_rate_board")(
                    lambda: compute_benchmark_rate_board(
                        benchmark_rows, board, as_of=benchmark_as_of
                    )
                ),
                "mmkt_rate_snapshot": _stage_timed("pf.mmkt_rate_snapshot")(
                    lambda: compute_mmkt_rate_snapshot(
                        _select_series(latest_by_series, mmkt_ids), mmkt_cfg
                    )
                ),
                "inflation": _stage_timed("pf.inflation")(
                    lambda: compute_inflation_explorer(
                        _select_series(latest_by_series, inflation_ids), infl_items
                    )
                ),
                "curve_spread_rolling": _stage_timed("pf.curve_spread_rolling")(
                    lambda: (
                        compute_curve_spread_rolling_affected(
                            _select_series(latest_by_series, spread_leg_ids),
                            affected_spreads,
                            curve_spread_rolling_ranges,
                        )
                        if curve_spread_rolling_ranges
                        else compute_curve_spread_rolling(
                            _select_series(latest_by_series, spread_leg_ids), spreads
                        )
                    )
                ),
                "credit_spread_rolling": _stage_timed("pf.credit_spread_rolling")(
                    lambda: compute_credit_spread_rolling(
                        _select_series(latest_by_series, credit_ids), credit_cfg
                    )
                ),
                "treasury_curve_rolling": _stage_timed("pf.treasury_curve_rolling")(
                    lambda: (
                        compute_treasury_curve_rolling_affected(
                            _select_series(latest_by_series, curve_ids),
                            tenors,
                            treasury_rolling_ranges,
                        )
                        if treasury_rolling_ranges
                        else compute_treasury_curve_rolling(
                            _select_series(latest_by_series, curve_ids), tenors
                        )
                    )
                ),
                "macro_regime_daily": _stage_timed("pf.macro_regime_daily")(
                    lambda: compute_macro_regime(
                        _select_series(latest_by_series, regime_ids), regime_cfg
                    )
                ),
                "series_lead_lag": _stage_timed("pf.series_lead_lag")(
                    lambda: compute_series_lead_lag(
                        _select_series(latest_by_series, stats_ids), stats_cfg
                    )
                ),
                "series_structural_breaks": _stage_timed("pf.series_structural_breaks")(
                    lambda: compute_series_structural_breaks(
                        _select_series(latest_by_series, stats_ids), stats_cfg
                    )
                ),
                "fomc": _stage_timed("pf.fomc")(
                    lambda: compute_fomc_probability(
                        _select_series(latest_by_series, fomc_ids), fomc_cfg
                    )
                ),
                "global_inflation": _stage_timed("pf.global_inflation")(
                    lambda: compute_global_inflation(
                        _select_series(latest_by_series, global_ids), global_cfg
                    )
                ),
                "global_policy_rates": _stage_timed("pf.global_policy_rates")(
                    lambda: compute_global_policy_rates(
                        _select_series(latest_by_series, global_ids), global_cfg
                    )
                ),
            }
        )

        dash = computed.pop("dashboard")
        self.conn.execute("DELETE FROM gold_macro_indicator_dashboard")
        self._insert("gold_macro_indicator_dashboard", dash["dashboard"])
        self.conn.execute("DELETE FROM gold_macro_indicator_sparkline")
        self._insert("gold_macro_indicator_sparkline", dash["sparkline"])
        self.conn.execute("DELETE FROM gold_macro_category_summary")
        self._insert("gold_macro_category_summary", dash["category_summary"])
        del dash

        curve = computed.pop("curve")
        self.conn.execute("DELETE FROM gold_treasury_curve")
        self._insert("gold_treasury_curve", curve["curve"])
        self.conn.execute("DELETE FROM gold_treasury_curve_metrics")
        self._insert("gold_treasury_curve_metrics", curve["metrics"])
        from fred_pipeline.ns_model import compute_yield_curve_ns_factors

        ns_factor_rows = compute_yield_curve_ns_factors(curve["curve"])
        self.conn.execute("DELETE FROM gold_yield_curve_ns_factors")
        self._insert("gold_yield_curve_ns_factors", ns_factor_rows)
        del curve

        # spec003 Phase 3: the first table restated per-entity instead of
        # fully rebuilt every run -- main-thread-only (checkpoint I/O), so
        # it's handled outside _compute_parallel entirely rather than as one
        # of its dict entries.
        _stage_timed("curve_spread_daily_incremental")(self._build_curve_spread_daily)(
            latest_by_series, spreads, touched, full
        )

        self.conn.execute("DELETE FROM gold_spread_inversion_episode")
        self._insert(
            "gold_spread_inversion_episode", computed.pop("spread_inversion_episode")
        )

        # Phase 4 rates complex: BMRK benchmark board, FUND funding tape +
        # stress gauge, CRDT credit spreads (configs under config/).
        self.conn.execute("DELETE FROM gold_benchmark_rate_board")
        self._insert("gold_benchmark_rate_board", computed.pop("benchmark_rate_board"))
        # spec003 Phase 3: third incremental table (tape), plus its always-
        # full-recompute cross-sectional companion (stress) -- see
        # _build_funding_stress_daily's docstring for why stress isn't
        # checkpointed like the tape is.
        _stage_timed("funding_tape_daily_incremental")(self._build_funding_tape_daily)(
            latest_by_series, funding_cfg, touched, full
        )
        funding_stress_rows = _stage_timed("funding_stress_daily")(
            self._build_funding_stress_daily
        )(funding_cfg)
        self.conn.execute("DELETE FROM gold_mmkt_rate_snapshot")
        self._insert("gold_mmkt_rate_snapshot", computed.pop("mmkt_rate_snapshot"))

        # spec003 Phase 3: second incremental table, same per-entity pattern
        # as gold_curve_spread_daily above. Unlike that table, downstream
        # code (compute_recession_probability's hy_oas_zscore feature) needs
        # the table's full current content, not just this build's delta --
        # read it back rather than threading the incremental method's
        # partial output through, since untouched instruments' rows never
        # leave the table in the first place.
        _stage_timed("credit_spread_daily_incremental")(
            self._build_credit_spread_daily
        )(latest_by_series, credit_cfg, touched, full)
        credit_rows = self._read("gold_credit_spread_daily")

        # Phase 2 Inflation Explorer (config/inflation_items.yml).
        inflation = computed.pop("inflation")
        self.conn.execute("DELETE FROM gold_inflation_explorer")
        self._insert("gold_inflation_explorer", inflation["explorer"])
        self.conn.execute("DELETE FROM gold_inflation_contribution")
        self._insert("gold_inflation_contribution", inflation["contribution"])
        del inflation

        # Rolling-window stats companions (windows 1/5/10/21/63/126/252 obs)
        # for the spread, credit, and curve daily tables.
        curve_spread_rolling = computed.pop("curve_spread_rolling")
        if curve_spread_rolling_ranges:
            curve_spread_rows, curve_spread_bounds = curve_spread_rolling
            for spread_name, (start, end) in sorted(curve_spread_bounds.items()):
                self.conn.execute(
                    "DELETE FROM gold_curve_spread_rolling "
                    "WHERE spread_name = ? AND observation_date >= ? "
                    "AND observation_date <= ?",
                    (spread_name, start, end),
                )
            self._insert("gold_curve_spread_rolling", curve_spread_rows)
            del curve_spread_rows, curve_spread_bounds
        else:
            self.conn.execute("DELETE FROM gold_curve_spread_rolling")
            self._insert("gold_curve_spread_rolling", curve_spread_rolling)
        del curve_spread_rolling
        self.conn.execute("DELETE FROM gold_credit_spread_rolling")
        self._insert(
            "gold_credit_spread_rolling", computed.pop("credit_spread_rolling")
        )
        treasury_curve_rolling = computed.pop("treasury_curve_rolling")
        if treasury_rolling_ranges:
            treasury_rows, treasury_bounds = treasury_curve_rolling
            for series_id, (start, end) in sorted(treasury_bounds.items()):
                self.conn.execute(
                    "DELETE FROM gold_treasury_curve_rolling "
                    "WHERE series_id = ? AND observation_date >= ? "
                    "AND observation_date <= ?",
                    (series_id, start, end),
                )
            self._insert("gold_treasury_curve_rolling", treasury_rows)
            del treasury_rows, treasury_bounds
        else:
            self.conn.execute("DELETE FROM gold_treasury_curve_rolling")
            self._insert("gold_treasury_curve_rolling", treasury_curve_rolling)
        del treasury_curve_rolling

        # Phase 5: regime playbook + statistical lab (config/regime.yml,
        # config/stats_pairs.yml).
        regime_rows = computed.pop("macro_regime_daily")
        self.conn.execute("DELETE FROM gold_macro_regime_daily")
        self._insert("gold_macro_regime_daily", regime_rows)

        # spec003 Phase 3: fifth incremental table. gold_macro_regime_daily
        # stays a full rebuild deliberately (see docs/handoffs/
        # pipeline_performance.md) -- it's a cross-sectional, one-row-per-
        # date composite requiring every pillar live, with as-of/staleness
        # carry-forward semantics where a single backfilled input can shift
        # which value gets carried into OTHER dates, not just extend the
        # series forward. gold_series_lead_lag/gold_series_structural_breaks
        # are deferred too (harder still -- no incremental algorithm at all,
        # full-sample Chow/Granger rescans -- and the whole-entity-touch
        # problem likely limits their payoff the same way it did for Gold
        # generally; see the handoff before assuming otherwise).
        _stage_timed("series_correlation_incremental")(self._build_series_correlation)(
            latest_by_series, stats_cfg, touched, full
        )

        self.conn.execute("DELETE FROM gold_series_lead_lag")
        self._insert("gold_series_lead_lag", computed.pop("series_lead_lag"))
        self.conn.execute("DELETE FROM gold_series_structural_breaks")
        self._insert(
            "gold_series_structural_breaks", computed.pop("series_structural_breaks")
        )

        # docs/handoffs/terminal_phase0_gaps.md item 3: FOMC rate
        # probabilities (config/fomc.yml) — option A, no CME connector;
        # derived from already-ingested FRED short-rate/target series.
        fomc = computed.pop("fomc")
        self.conn.execute("DELETE FROM gold_fomc_probability")
        self._insert("gold_fomc_probability", fomc["probability"])
        self.conn.execute("DELETE FROM gold_fomc_meeting_path")
        self._insert("gold_fomc_meeting_path", fomc["meeting_path"])
        del fomc

        # Phase 6: global inflation / policy rates + the Power BI catalog
        # (config/global_series.yml; catalog from global_views.POWERBI_CATALOG).
        self.conn.execute("DELETE FROM gold_global_inflation")
        self._insert("gold_global_inflation", computed.pop("global_inflation"))
        self.conn.execute("DELETE FROM gold_global_policy_rates")
        self._insert("gold_global_policy_rates", computed.pop("global_policy_rates"))
        del computed
        self.conn.execute("DELETE FROM gold_powerbi_catalog")
        self._insert("gold_powerbi_catalog", powerbi_catalog_rows())

        # No later model needs the complete Latest universe. Preserve only
        # USREC and the configured inflation inputs, then release the 20M-row
        # list and its per-series index before raw equity history is loaded.
        from fred_pipeline.inflation_model import load_inflation_forecast_config

        inf_cfg = None
        try:
            inf_cfg = load_inflation_forecast_config()
        except (OSError, ValueError) as exc:
            log.warning("Using default inflation forecast config: %s", exc)
        model_latest_ids = {RECESSION_SERIES}
        if inf_cfg is not None:
            model_latest_ids.update(inf_cfg.series)
            model_latest_ids.update(
                series_id for pair in inf_cfg.var_pairs for series_id in pair
            )
        else:
            model_latest_ids.update(("CPIAUCSL", "PCEPI"))
        model_latest = (
            self._read_gold_latest_subset(series_ids=sorted(model_latest_ids))
            if bounded_latest
            else _select_series(latest_by_series, model_latest_ids)
        )
        latest_by_series = {}
        latest = []

        # Equity slice: canonical price return, constituents (iShares), total
        # return (Tiingo). Feed source-filtered Silver rows so the shared
        # <ticker>:close namespace can't collapse vendor rows before canonical
        # selection (equity data is non-vintage → one row per source/id/date).
        from fred_pipeline.equity_views import (
            compute_equity_price_reconciliation,
            compute_equity_return_daily,
            compute_implied_realized_vol_gap,
            compute_index_constituents,
            compute_realized_volatility,
            select_canonical_equity_price_rows,
        )

        from fred_pipeline.io.gold_dependencies import (
            DependencyCache,
            TRI_CONFIG_HASH,
            changed_sources,
            fingerprint,
            unchanged,
        )
        from dataclasses import asdict

        dependencies = DependencyCache(self, full=full)
        source_changes = changed_sources(self, touched)
        price_tables = (
            "gold_equity_return_daily",
            "gold_equity_price_reconciliation",
            "gold_realized_volatility",
        )
        from fred_pipeline.equity_reconciliation_config import (
            load_equity_reconciliation_config,
        )

        reconciliation_cfg = load_equity_reconciliation_config()
        price_key = fingerprint(
            {
                "version": 1,
                "inputs": "stooq+tiingo.adjClose",
                "reconciliation": asdict(reconciliation_cfg),
            }
        )
        price_state = dependencies.get("prices", price_key, price_tables)
        prices_changed = bool(
            any(s.endswith(":close") for s in source_changes["stooq"])
            or any(s.endswith(":adjClose") for s in source_changes["tiingo"])
        )
        eq_return_rows = None
        if price_state is None or prices_changed:
            stooq_rows = _stage_timed("read_silver_stooq")(
                self._read_gold_silver_subset
            )(sources=("stooq",), series_id_suffixes=("close",))
            tiingo_price_rows = _stage_timed("read_silver_tiingo_prices")(
                self._read_gold_silver_subset
            )(sources=("tiingo",), series_id_suffixes=("adjClose",))
            canonical_price_rows = _stage_timed("equity_canonical_prices")(
                select_canonical_equity_price_rows
            )(stooq_rows, tiingo_price_rows)
            eq_return_rows = _stage_timed("equity_return_daily")(
                compute_equity_return_daily
            )(canonical_price_rows)
            self.conn.execute("DELETE FROM gold_equity_return_daily")
            self._insert("gold_equity_return_daily", eq_return_rows)
            self.conn.execute("DELETE FROM gold_equity_price_reconciliation")
            self._insert(
                "gold_equity_price_reconciliation",
                _stage_timed("equity_price_reconciliation")(
                    compute_equity_price_reconciliation
                )(stooq_rows, tiingo_price_rows, cfg=reconciliation_cfg),
            )
            self.conn.execute("DELETE FROM gold_realized_volatility")
            self._insert(
                "gold_realized_volatility",
                _stage_timed("realized_volatility")(compute_realized_volatility)(
                    canonical_price_rows
                ),
            )
            price_state = dependencies.put("prices", price_key, price_tables)
            del canonical_price_rows, stooq_rows, tiingo_price_rows
        else:
            unchanged("equity_prices")

        holdings_key = fingerprint({"version": 1, "inputs": "ishares"})
        holdings_tables = ("gold_index_constituents",)
        if (
            dependencies.get("holdings", holdings_key, holdings_tables) is None
            or source_changes["ishares"]
        ):
            ishares_rows = _stage_timed("read_silver_ishares")(
                self._read_gold_silver_subset
            )(sources=("ishares",))
            self.conn.execute("DELETE FROM gold_index_constituents")
            self._insert(
                "gold_index_constituents",
                _stage_timed("index_constituents")(compute_index_constituents)(
                    ishares_rows
                ),
            )
            dependencies.put("holdings", holdings_key, holdings_tables)
            del ishares_rows
        else:
            unchanged("index_constituents")
        vix_rows = [
            dict(row)
            for row in self.conn.execute(
                "SELECT series_id, observation_date, value, is_missing "
                "FROM gold_fred_latest_observation WHERE series_id = 'VIXCLS'"
            ).fetchall()
        ]
        spy_vol_rows = [
            dict(row)
            for row in self.conn.execute(
                """SELECT ticker, observation_date, "window", realized_vol_pct
               FROM gold_realized_volatility
               WHERE ticker = 'SPY' AND "window" = 21"""
            ).fetchall()
        ]
        self.conn.execute("DELETE FROM gold_implied_realized_vol_gap_daily")
        self._insert(
            "gold_implied_realized_vol_gap_daily",
            _stage_timed("implied_realized_vol_gap")(compute_implied_realized_vol_gap)(
                vix_rows, spy_vol_rows
            ),
        )
        if getattr(self, "_bounded_gold_memory", False):
            eq_return_rows = None

        # Validate the inner entity checkpoints before bypassing its raw input.
        tri_tables = ("gold_equity_total_return_index",)
        tri_state = dependencies.get("total_return", TRI_CONFIG_HASH, tri_tables)
        tri_checkpoints = self._load_checkpoints("gold_equity_total_return_index")
        tri_compatible = (
            tri_state is not None
            and sorted(tri_checkpoints) == tri_state.get("entities")
            and all(
                c["config_hash"] == TRI_CONFIG_HASH for c in tri_checkpoints.values()
            )
        )
        tri_ids = {
            sid
            for sid in source_changes["tiingo"]
            if sid.rpartition(":")[2] in {"close", "divCash", "splitFactor"}
        }
        if not tri_compatible or tri_ids:
            if not tri_compatible and not full:
                # A missing output or incompatible outer record must also
                # invalidate inner progress, otherwise it could skip recovery.
                self._clear_checkpoints("gold_equity_total_return_index")
            read_ids = (
                sorted(
                    {
                        ticker + ":" + field
                        for sid in tri_ids
                        for ticker in [sid.rpartition(":")[0]]
                        for field in ("close", "divCash", "splitFactor")
                    }
                )
                if tri_compatible
                else []
            )
            tiingo_total_return_rows = []
            read_starts = {}
            if tri_compatible:
                for ticker in {sid.rpartition(":")[0] for sid in tri_ids}:
                    checkpoint = tri_checkpoints.get(ticker)
                    fields = [
                        ticker + ":" + f for f in ("close", "divCash", "splitFactor")
                    ]
                    changed_dates = [touched[sid] for sid in fields if sid in touched]
                    if (
                        checkpoint
                        and changed_dates
                        and min(changed_dates) > checkpoint["frontier_date"]
                    ):
                        # Returns resume from checkpoint state, while trailing
                        # dividends still need a complete ACT/365 lookback.
                        cutoff = (
                            _dt.date.fromisoformat(checkpoint["frontier_date"])
                            - _dt.timedelta(days=365)
                        ).isoformat()
                        read_starts.update({sid: cutoff for sid in fields})
            for selected_ids in batches(read_ids) if read_ids else [()]:
                tiingo_total_return_rows.extend(
                    _stage_timed("read_silver_tiingo_total_return")(
                        self._read_gold_silver_subset
                    )(
                        sources=("tiingo",),
                        series_ids=selected_ids,
                        series_id_suffixes=("close", "divCash", "splitFactor"),
                        start_dates={
                            sid: read_starts[sid]
                            for sid in selected_ids
                            if sid in read_starts
                        },
                    )
                )
            _stage_timed("equity_total_return_index_incremental")(
                self._build_equity_total_return_index
            )(tiingo_total_return_rows, touched, full)
            if full:
                # The reference full build intentionally clears entity state.
                dependencies.clear("total_return")
            else:
                dependencies.put(
                    "total_return",
                    TRI_CONFIG_HASH,
                    tri_tables,
                    entities=sorted(
                        self._load_checkpoints("gold_equity_total_return_index")
                    ),
                )
            del tiingo_total_return_rows
        else:
            unchanged("equity_total_return_index_incremental")

        from fred_pipeline.equity_views import compute_equal_weight_participation

        pair_rows = [
            dict(row)
            for row in self.conn.execute(
                "SELECT ticker, observation_date, total_return_index "
                "FROM gold_equity_total_return_index WHERE ticker IN ('RSP', 'SPY')"
            ).fetchall()
        ]
        self.conn.execute("DELETE FROM gold_equal_weight_participation_daily")
        self._insert(
            "gold_equal_weight_participation_daily",
            _stage_timed("equal_weight_participation")(
                compute_equal_weight_participation
            )(pair_rows),
        )

        # ML pipeline: ML-0 feature matrix → ML-2 PCA scores/loadings → ML-4 anomaly.
        from fred_pipeline.anomaly import compute_macro_anomaly_scores
        from fred_pipeline.macro_pca import compute_macro_factor_scores
        from fred_pipeline.ml_features import compute_ml_feature_matrix

        ml_matrix = _stage_timed("ml_feature_matrix")(compute_ml_feature_matrix)(
            feature_transform_rows, ml_cfg
        )
        self.conn.execute("DELETE FROM gold_ml_feature_matrix")
        self._insert("gold_ml_feature_matrix", ml_matrix)

        n_comp = ml_cfg.n_components if ml_cfg else 5
        pca = _stage_timed("macro_factor_scores")(compute_macro_factor_scores)(
            ml_matrix, n_components=n_comp
        )
        self.conn.execute("DELETE FROM gold_macro_factor_scores")
        self._insert("gold_macro_factor_scores", pca["scores"])
        self.conn.execute("DELETE FROM gold_macro_factor_loadings")
        self._insert("gold_macro_factor_loadings", pca["loadings"])

        anom_thresh = ml_cfg.anomaly_threshold if ml_cfg else 0.99
        self.conn.execute("DELETE FROM gold_macro_anomaly_scores")
        self._insert(
            "gold_macro_anomaly_scores",
            _stage_timed("macro_anomaly_scores")(compute_macro_anomaly_scores)(
                pca["scores"], anomaly_threshold=anom_thresh
            ),
        )

        # ML-5: Equity factor attribution (rolling OLS vs PCA macro factors).
        from fred_pipeline.equity_factor_attribution import (
            compute_equity_factor_attribution,
            compute_equity_factor_implied_return,
            load_equity_factor_config,
        )

        ef_cfg = None
        try:
            ef_cfg = load_equity_factor_config()
        except (OSError, ValueError) as exc:
            log.warning("Using default equity factor config: %s", exc)
        factor_tables = (
            "gold_equity_factor_attribution",
            "gold_equity_factor_implied_return",
        )
        factor_key = fingerprint(
            {
                "version": 1,
                "prices": price_state["generation"],
                "scores": pca["scores"],
                "config": asdict(ef_cfg) if ef_cfg else None,
            }
        )
        if dependencies.get("equity_factors", factor_key, factor_tables) is None:
            if eq_return_rows is None:
                eq_return_rows = self._read("gold_equity_return_daily")
            attribution_rows = _stage_timed("equity_factor_attribution")(
                compute_equity_factor_attribution
            )(eq_return_rows, pca["scores"], cfg=ef_cfg)
            self.conn.execute("DELETE FROM gold_equity_factor_attribution")
            self._insert("gold_equity_factor_attribution", attribution_rows)

            # ML-5b: Factor-implied return decomposition.
            self.conn.execute("DELETE FROM gold_equity_factor_implied_return")
            self._insert(
                "gold_equity_factor_implied_return",
                _stage_timed("equity_factor_implied_return")(
                    compute_equity_factor_implied_return
                )(attribution_rows, pca["scores"], eq_return_rows, cfg=ef_cfg),
            )

            dependencies.put("equity_factors", factor_key, factor_tables)
        else:
            unchanged("equity_factors")
        del eq_return_rows

        # ML-3: Expanding IRLS logistic recession probability model.
        from fred_pipeline.recession_model import (
            compute_recession_probability,
            load_recession_model_config,
        )

        rec_cfg = None
        try:
            rec_cfg = load_recession_model_config()
        except (OSError, ValueError) as exc:
            log.warning("Using default recession model config: %s", exc)
        from fred_pipeline.recession_model import recession_input_key

        rec_inputs = dict(
            ns_factor_rows=ns_factor_rows,
            feature_transform_rows=feature_transform_rows,
            credit_spread_rows=credit_rows,
            funding_stress_rows=funding_stress_rows,
            regime_rows=regime_rows,
            cfg=rec_cfg,
        )
        rec_key = recession_input_key(model_latest, **rec_inputs)
        rec_tables = ("gold_recession_probability_daily",)
        if dependencies.get("recession", rec_key, rec_tables) is None:
            self.conn.execute("DELETE FROM gold_recession_probability_daily")
            self._insert(
                "gold_recession_probability_daily",
                _stage_timed("recession_probability")(compute_recession_probability)(
                    model_latest, **rec_inputs
                ),
            )
            dependencies.put("recession", rec_key, rec_tables)
        else:
            unchanged("recession_probability")

        # ML-6: Short-horizon inflation forecasting (AR + VAR on CPI/PCE MoM).
        from fred_pipeline.inflation_model import compute_inflation_forecast

        self.conn.execute("DELETE FROM gold_inflation_forecast")
        self._insert(
            "gold_inflation_forecast",
            _stage_timed("inflation_forecast")(compute_inflation_forecast)(
                model_latest, cfg=inf_cfg
            ),
        )

        if _STAGE_TIMING_ENABLED:
            log.info(
                "gold.row_counts silver=%d latest=%d",
                self._gold_silver_rows_read,
                latest_row_count,
            )

        # spec003 Phase 3: only advance the watermark once every table above
        # has succeeded -- build_gold() rolls back the whole transaction on
        # any exception, so an update here that never executes (because an
        # earlier step raised) is exactly the right "don't advance past data
        # a failed build never actually incorporated" behavior.
        finish_refresh(self, core_plan)
        self._set_build_watermark(new_watermark)

        return {
            k: "ok"
            for k in (
                "fred_point_in_time",
                "fred_latest_observation",
                "fred_macro_feature_daily",
                "fred_feature_transforms",
                "fred_series_zscore_rolling",
                "zscore_heatmap",
                "fred_curve_spread",
                "fred_cross_series_feature",
                "fred_cross_series_feature_pit",
                "fred_source_reconciliation",
                "fred_company_fundamentals",
                "fred_company_ratios",
                "fred_revision_stats",
                "dim_series",
                "dim_date",
                "market_calendar",
                "macro_indicator_dashboard",
                "macro_indicator_sparkline",
                "macro_category_summary",
                "treasury_curve",
                "treasury_curve_metrics",
                "yield_curve_ns_factors",
                "curve_spread_daily",
                "spread_inversion_episode",
                "benchmark_rate_board",
                "funding_tape_daily",
                "funding_stress_daily",
                "mmkt_rate_snapshot",
                "credit_spread_daily",
                "inflation_explorer",
                "inflation_contribution",
                "curve_spread_rolling",
                "credit_spread_rolling",
                "treasury_curve_rolling",
                "macro_regime_daily",
                "series_correlation",
                "series_lead_lag",
                "series_structural_breaks",
                "global_inflation",
                "global_policy_rates",
                "powerbi_catalog",
                "equity_return_daily",
                "index_constituents",
                "equity_total_return_index",
                "equal_weight_participation_daily",
                "equity_price_reconciliation",
                "realized_volatility",
                "implied_realized_vol_gap_daily",
                "ml_feature_matrix",
                "macro_factor_scores",
                "macro_factor_loadings",
                "macro_anomaly_scores",
                "equity_factor_attribution",
                "equity_factor_implied_return",
                "recession_probability_daily",
                "inflation_forecast",
            )
        }

    def point_in_time_features(self, as_of: str) -> list[dict[str, Any]]:
        """Each series' value captured and valid on ``as_of``."""
        from fred_pipeline.features import point_in_time_snapshot

        silver = self._read("silver_fred_observation_history")
        for r in silver:
            r["is_missing"] = bool(r.get("is_missing"))
            r["is_deleted"] = bool(r.get("is_deleted"))
        return point_in_time_snapshot(silver, as_of)

    def write_lifecycle(self, rows: list[dict[str, Any]]) -> int:
        return self._insert("meta_fred_series_lifecycle", rows)

    def write_drift(self, rows: list[dict[str, Any]]) -> int:
        return self._insert("meta_fred_series_drift", rows)

    def latest_observation_dates(
        self, series_ids: Sequence[str] | None = None
    ) -> dict[str, str]:
        """Most recent ingested ``observation_date`` per series, any source.

        Reads already-ingested Silver rows rather than calling a live API, so
        it works uniformly across FRED, Tiingo, BLS, EIA, etc. Used by
        source-agnostic staleness checks (see ``governance/reconcile.py``).
        """
        if series_ids is not None and not series_ids:
            return {}
        sql = (
            "SELECT series_id, MAX(observation_date) FROM silver_fred_observation "
            "WHERE is_missing = 0"
        )
        params: list[Any] = []
        if series_ids:
            placeholders = ",".join("?" * len(series_ids))
            sql += f" AND series_id IN ({placeholders})"
            params.extend(series_ids)
        sql += " GROUP BY series_id"
        cur = self.conn.execute(sql, params)
        return {row[0]: row[1] for row in cur.fetchall() if row[1] is not None}

    def write_staleness(self, rows: list[dict[str, Any]]) -> int:
        return self._insert("meta_series_staleness", rows)

    def write_release_calendar(self, rows: list[dict[str, Any]]) -> int:
        # Full-refresh (not append): it's a re-fetched forward schedule, not
        # an accumulating observation history, so overwrite each run.
        self.conn.execute("DELETE FROM gold_release_calendar")
        self.conn.commit()
        return self._insert("gold_release_calendar", rows)

    def persist_run_state(self, run: EtlRun) -> None:
        self._insert("audit_etl_run", [run.to_row()], upsert_keys=["run_id"])

    def persist_series_run(self, series_run: EtlSeriesRun) -> None:
        self.conn.execute(
            "DELETE FROM audit_etl_series_run WHERE run_id = ? AND series_id = ?",
            (series_run.run_id, series_run.series_id),
        )
        self._insert("audit_etl_series_run", [series_run.to_row()])

    def persist_series_runs(self, series_runs: Sequence[EtlSeriesRun]) -> None:
        """Replace one run's series audit rows with one batch insert.

        Incremental audit checkpoints retain ``persist_series_run`` above.
        The final run audit must not issue one SQLite transaction per series,
        particularly when Spec014 has intentionally deferred all data writes.
        """
        if not series_runs:
            return
        run_ids = {series_run.run_id for series_run in series_runs}
        if len(run_ids) != 1:
            raise ValueError("persist_series_runs requires one run_id")
        self.conn.execute(
            "DELETE FROM audit_etl_series_run WHERE run_id = ?",
            (next(iter(run_ids)),),
        )
        self._insert("audit_etl_series_run", [s.to_row() for s in series_runs])

    def persist_run(self, run: EtlRun) -> None:
        self.persist_run_state(run)
        self.persist_series_runs(run.series_runs)

    def persist_dq(self, run_id: str, report: QualityReport) -> None:
        self.persist_dq_reports(run_id, [report])

    @timed("audit.quality", log_completion=False)
    def persist_dq_reports(self, run_id: str, reports: list[QualityReport]) -> None:
        self._insert(
            "audit_data_quality_result",
            [row for report in reports for row in dq_rows(run_id, report)],
        )

    def close(self) -> None:
        self.conn.close()

    # ---- convenience for interactive/local use -------------------------

    def query(
        self,
        sql: str,
        params: Sequence[Any] = (),
        *,
        caller: str = "",
    ) -> list[dict[str, Any]]:
        """Run an ad-hoc SQL query and return rows as dicts.

        Logs to ``audit_query_log`` (docs/handoffs/
        governance_and_access_control.md item 2) -- a query-level access log
        for this backend, which has no Unity-Catalog-style built-in one.
        ``caller`` is an optional free-text label for who/what issued the
        query (e.g. a notebook name); left blank when unknown. The query
        text itself isn't stored, only a hash, so the log can't leak
        sensitive literals embedded in ad-hoc SQL.
        """
        self._log_query(sql, caller=caller)
        cur = self.conn.execute(sql, params)
        return [dict(row) for row in cur.fetchall()]

    def _log_query(self, sql: str, *, caller: str = "") -> None:
        query_hash = hashlib.sha256(sql.encode("utf-8")).hexdigest()
        self.conn.execute(
            "INSERT INTO audit_query_log (queried_at, query_text_hash, caller) "
            "VALUES (?, ?, ?)",
            (_dt.datetime.now(_dt.timezone.utc).isoformat(), query_hash, caller),
        )
        if not self._defer_commits:
            self.conn.commit()

    def tables(self) -> list[str]:
        cur = self.conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
        )
        return [row[0] for row in cur.fetchall()]
