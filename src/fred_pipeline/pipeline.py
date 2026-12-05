"""End-to-end orchestration: manifest → Bronze → Silver → DQ → Gold → audit.

This is the module a Databricks job (or a local CLI) calls. It wires the
Spark-free core (client, transform, quality, audit) to the Spark I/O layer and
records a complete, auditable trail for every run.

The orchestrator is defensive per-series: one series failing (bad id, DQ error
under a strict profile, network exhaustion) is recorded and the run continues,
finishing as ``PARTIAL`` rather than losing all progress.
"""

from __future__ import annotations

import json
import logging
import os
from collections import defaultdict
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from functools import wraps
from typing import Any

from fred_pipeline.audit import EtlRun, EtlSeriesRun, RunStatus
from fred_pipeline.bronze import build_bronze_row
from fred_pipeline.config import Environment, PipelineConfig
from fred_pipeline.manifest import (
    FREQUENCY_MAX_AGE_DAYS,
    LoadType,
    SeriesSpec,
    all_series,
    load_manifests,
)
from fred_pipeline.network import (
    NetworkPreflightError,
    RunSessions,
    _origin,
    select_route,
)
from fred_pipeline.quality import run_quality_checks
from fred_pipeline.sources.base import HTTPSource, SourceClient
from fred_pipeline.sources.bea import BEAClient
from fred_pipeline.sources.bis import BISClient
from fred_pipeline.sources.bls import BLSClient
from fred_pipeline.sources.census import CensusClient
from fred_pipeline.sources.ecb import ECBClient
from fred_pipeline.sources.eia import EIAClient
from fred_pipeline.sources.fred import FredClient
from fred_pipeline.sources.french import FrenchClient
from fred_pipeline.sources.imf import IMFClient
from fred_pipeline.sources.ishares import ISharesClient
from fred_pipeline.sources.oecd import OECDClient
from fred_pipeline.sources.sec import SECClient
from fred_pipeline.sources.stooq import StooqClient
from fred_pipeline.sources.tiingo import TiingoClient
from fred_pipeline.sources.treasury import TreasuryClient
from fred_pipeline.sources.worldbank import WorldBankClient
from fred_pipeline.timing import timed
from fred_pipeline.performance import (
    current_performance,
    performance_run,
    set_span_outcome,
    span,
    submit_with_context,
)
from fred_pipeline.transform import assign_revision_numbers, normalize_observations
from fred_pipeline.warehouse import SparkWarehouse, Warehouse

log = logging.getLogger("fred_pipeline")

# Full-vintage real-time window for point-in-time enabled series.
FULL_VINTAGE_START = "1776-07-04"
FULL_VINTAGE_END = "9999-12-31"


class BatchBufferLimitExceeded(RuntimeError):
    """Raised before durable writes when a run-batched buffer exceeds its cap."""


@dataclass
class BufferedSeriesOutcome:
    """Validated per-series material retained until a run-batched flush."""

    series_run: EtlSeriesRun
    bronze_row: dict[str, Any]
    silver_rows: list[dict[str, Any]]
    report: Any
    observations_extracted: int


def _make_fred(
    config: PipelineConfig, *, session: Any = None, client_class=None
) -> SourceClient:
    return (FredClient if client_class is None else client_class)(
        api_key=config.fred_api_key,
        base_url=config.fred_base_url,
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "fred"),
        session=session,
    )


def _make_bls(config: PipelineConfig) -> SourceClient:
    # BLS keyless works at a lower quota; a key is used if one is configured.
    return BLSClient(
        api_key=getattr(config, "bls_api_key", "") or None,
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "bls"),
    )


def _make_eia(config: PipelineConfig) -> SourceClient:
    # EIA requires a key; EIAClient raises if one isn't configured.
    return EIAClient(
        api_key=getattr(config, "eia_api_key", "") or "",
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "eia"),
    )


def _make_ecb(config: PipelineConfig) -> SourceClient:
    return ECBClient(
        base_url=config.ecb_base_url,
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "ecb"),
    )


def _make_oecd(config: PipelineConfig) -> SourceClient:
    return OECDClient(
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "oecd"),
    )


def _make_imf(config: PipelineConfig) -> SourceClient:
    # Keyless (unconfirmed -- see sources/imf.py's module docstring). No
    # manifest ships with this yet; wiring the factory is what "adding a
    # source" means in this codebase, independent of activation.
    return IMFClient(
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "imf"),
    )


def _make_treasury(config: PipelineConfig) -> SourceClient:
    return TreasuryClient(
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "treasury"),
    )


def _make_worldbank(config: PipelineConfig) -> SourceClient:
    return WorldBankClient(
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "worldbank"),
    )


def _make_bis(config: PipelineConfig) -> SourceClient:
    return BISClient(
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "bis"),
    )


def _make_bea(config: PipelineConfig) -> SourceClient:
    # BEA requires a key; BEAClient raises if one isn't configured.
    return BEAClient(
        api_key=getattr(config, "bea_api_key", "") or "",
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "bea"),
    )


def _make_census(config: PipelineConfig) -> SourceClient:
    # Census works keyless at a lower quota; a key is used if configured.
    return CensusClient(
        api_key=getattr(config, "census_api_key", "") or None,
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "census"),
    )


def _make_sec(config: PipelineConfig) -> SourceClient:
    # SEC is keyless but requires a descriptive User-Agent (contact). The target
    # income-statement duration comes from SEC_PERIOD (default quarterly).
    from fred_pipeline.sources.sec import resolve_sec_period

    return SECClient(
        user_agent=getattr(config, "sec_user_agent", "") or None,
        period=resolve_sec_period(),
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "sec"),
    )


def _make_stooq(config: PipelineConfig) -> SourceClient:
    # Stooq daily OHLCV (equity price return); CSV downloads may require a key.
    return StooqClient(
        api_key=getattr(config, "stooq_api_key", "") or "",
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "stooq"),
    )


def _make_ishares(config: PipelineConfig) -> SourceClient:
    # Keyless ETF-holdings CSV (index constituents / symbol universe).
    return ISharesClient(
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "ishares"),
    )


def _make_french(config: PipelineConfig) -> SourceClient:
    # Keyless Fama-French factor-return ZIP/CSV (Kenneth French Data Library).
    return FrenchClient(
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "french"),
    )


def _normalize_tiingo_keys(value: Any) -> list[str]:
    """``tiingo_api_key`` may be a single string (the common case) or a list
    of several account keys to rotate through when one's hourly quota is
    exhausted (Tiingo's free-tier quota is tracked per key/account, not per
    IP). Accepts either shape; returns a clean list, dropping blanks."""
    if isinstance(value, str):
        return [value] if value else []
    if isinstance(value, (list, tuple)):
        return [str(v) for v in value if v]
    return []


def _make_tiingo(config: PipelineConfig) -> SourceClient:
    # Tiingo requires a (free) key; TiingoClient raises if one isn't configured.
    keys = _normalize_tiingo_keys(getattr(config, "tiingo_api_key", ""))
    primary, backups = (keys[0], keys[1:]) if keys else ("", [])
    return TiingoClient(
        api_key=primary,
        backup_api_keys=backups,
        timeout=config.request_timeout_seconds,
        max_retries=config.max_retries,
        rate_limit_per_minute=_rate_limit_for_source(config, "tiingo"),
    )


# Registry of source name -> client factory. Adding a source is one entry here
# plus its client module under fred_pipeline.sources.
SOURCE_FACTORIES = {
    "fred": _make_fred,
    "bls": _make_bls,
    "eia": _make_eia,
    "ecb": _make_ecb,
    "oecd": _make_oecd,
    "imf": _make_imf,
    "treasury": _make_treasury,
    "worldbank": _make_worldbank,
    "bis": _make_bis,
    "bea": _make_bea,
    "census": _make_census,
    "sec": _make_sec,
    "stooq": _make_stooq,
    "ishares": _make_ishares,
    "tiingo": _make_tiingo,
    "french": _make_french,
}

# Sources that require an API key to call, mapped to the PipelineConfig
# attribute holding it. Sources not listed can run keyless (BLS, Census,
# Treasury, World Bank, SEC, iShares).
SOURCE_KEY_REQUIREMENTS = {
    "fred": "fred_api_key",
    "eia": "eia_api_key",
    "bea": "bea_api_key",
    "stooq": "stooq_api_key",
    "tiingo": "tiingo_api_key",
}


def missing_source_keys(
    config: PipelineConfig, sources: Iterable[str]
) -> dict[str, str]:
    """Return ``{source: config_attr}`` for sources whose required key is unset.

    Lets a caller validate that a run has the keys the *active* sources need,
    instead of demanding a FRED key unconditionally.
    """
    missing: dict[str, str] = {}
    for source in sources:
        attr = SOURCE_KEY_REQUIREMENTS.get(source)
        if attr and not getattr(config, attr, ""):
            missing[source] = attr
    return missing


def _parse_source_int_overrides(raw: str, setting: str) -> dict[str, int]:
    """Parse ``fred=16,tiingo=1`` style per-source integer overrides."""
    out: dict[str, int] = {}
    for part in (raw or "").split(","):
        item = part.strip()
        if not item:
            continue
        if "=" not in item:
            raise ValueError(f"{setting} entries must look like 'source=N'")
        source, value = item.split("=", 1)
        source = source.strip().lower()
        if not source:
            raise ValueError(f"{setting} contains an empty source")
        n = int(value.strip())
        if n < 1:
            raise ValueError(f"{setting} values must be >= 1")
        out[source] = n
    return out


def _parse_source_worker_overrides(raw: str) -> dict[str, int]:
    return _parse_source_int_overrides(raw, "source_extract_workers")


def _parse_source_rate_overrides(raw: str) -> dict[str, int]:
    return _parse_source_int_overrides(raw, "source_rate_limits")


def _rate_limit_for_source(config: PipelineConfig, source: str) -> int:
    """Request-per-minute cap for one source client."""
    source = source.lower()
    overrides = _parse_source_rate_overrides(config.source_rate_limits)
    if source in overrides:
        return overrides[source]
    if "*" in overrides:
        return overrides["*"]
    defaults = {
        "fred": config.rate_limit_per_minute,
        "bls": 25,
        "eia": 60,
        "ecb": 60,
        "oecd": 30,
        "imf": 30,
        "treasury": 120,
        "worldbank": 60,
        "bis": 30,
        "bea": 100,
        "census": 30,
        "sec": 300,
        "stooq": 20,
        "ishares": 30,
        "tiingo": 10,
        "french": 20,
    }
    return defaults.get(source, 60)


def _extract_workers_for_source(config: PipelineConfig, source: str) -> int:
    """Worker count for one source-specific extraction pool.

    FRED can use the configured default because its shared rate limiter still
    gates aggregate request issuance. Tiingo gets a conservative default cap to
    reduce quota-burst 429s; callers can override any source with
    ``source_extract_workers`` / ``FRED_SOURCE_EXTRACT_WORKERS``.
    """
    total = max(1, config.extract_workers)
    overrides = _parse_source_worker_overrides(config.source_extract_workers)
    source = source.lower()
    if source in overrides:
        return overrides[source]
    if "*" in overrides:
        return overrides["*"]
    if source in {"tiingo", "stooq"}:
        return min(2, total)
    if source in {"worldbank", "bis"}:
        return min(8, total)
    return total


# Minimum time since a series' last changed Silver row before it counts as "due"
# again, per publication cadence (spec007 §5). Deliberately looser than the
# nominal cadence -- a false "not due" wastes a print until next run; a false
# "due" only costs a wasted pull. Validated against real per-source publish
# calendars 2026-09-13 (spec007 §5/§10 item 5 -- see that doc for sources
# and the reasoning behind each number below, not just the starting guess):
# - daily/business_daily: confirmed safe as originally set.
# - weekly: ICSA's worst real gap (holiday-shifted release) is exactly 6
#   days -- tightened from 6 to 5 to restore genuine margin.
# - monthly: the real 2026 CPI calendar's minimum gap is exactly 27 days --
#   tightened from 27 to 25 for the same reason.
# - quarterly: NOT once per ~91 days for the series actually tagged this
#   way (GDP, BEA NIPA, BLS productivity) -- each gets three revisions per
#   quarter roughly 25-35 days apart (advance/second/third estimates).
#   85 days would silently skip the second and third revisions entirely.
#   Tightened to 25 days, the same real cadence as monthly -- "quarterly"
#   now functionally behaves like "monthly" for these series. That's a
#   deliberate safety-first choice, not a taxonomy fix: a future revision
#   could split "quarterly" into single-release vs. multi-revision
#   sub-cadences if the distinction matters later, but converging on the
#   safe number now beats leaving a known silent-staleness gap live.
# - annual: World Bank (the only source using this tag) revises data
#   outside its nominal annual cycle (a twice-yearly companion dataset,
#   plus retroactive methodology revisions) -- tightened from 360 to 180.
_CADENCE_MIN_INTERVAL: dict[str, timedelta] = {
    "daily": timedelta(hours=20),
    "business_daily": timedelta(hours=20),
    "weekly": timedelta(days=5),
    "monthly": timedelta(days=25),
    "quarterly": timedelta(days=25),
    "annual": timedelta(days=180),
}


def _series_is_due(
    expected_update_frequency: str,
    last_ingested_at: str | None,
    now: datetime,
    *,
    latest_period: str | None = None,
    observation_frequency: str = "",
) -> bool:
    """Decide whether a series is due for extraction this run (spec007).

    Pure and free of any ``Pipeline``/warehouse dependency so its date-math
    edge cases are directly unit-testable. A series is always due when it has
    has no Silver observations (``last_ingested_at is None``) or when
    ``expected_update_frequency`` is missing/unrecognized -- both fall back to
    today's "always attempt" behavior rather than a new way to silently
    under-serve data. ``last_ingested_at`` is an ISO 8601 timestamp (as written
    to ``silver_fred_observation.ingested_at``); an unchanged re-pull leaves
    that timestamp intact. Naive timestamps are assumed UTC. For FRED, a
    supplied observation period older than its existing frequency threshold
    overrides cadence gating; fresh data retain the usual cadence.
    """
    if latest_period is not None:
        try:
            threshold = FREQUENCY_MAX_AGE_DAYS.get(observation_frequency)
            if (
                threshold is not None
                and (now.date() - date.fromisoformat(latest_period)).days > threshold
            ):
                return True
        except (TypeError, ValueError):
            return True  # Malformed period evidence must not suppress a poll.
    if last_ingested_at is None:
        return True
    interval = _CADENCE_MIN_INTERVAL.get(expected_update_frequency)
    if interval is None:
        return True
    last = datetime.fromisoformat(last_ingested_at)
    if last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    return now - last >= interval


def _with_run_network(func):
    @wraps(func)
    def wrapped(self, specs, *args, **kwargs):
        specs = list(specs)
        self._last_run = None
        with self._run_network(
            specs,
            include_calendar=kwargs.get("build_gold_layer", True),
            refresh_fomc=kwargs.get("refresh_fomc_calendar", False),
        ):
            try:
                return func(self, specs, *args, **kwargs)
            except BaseException as exc:
                if self._last_run is not None:
                    self._last_run.status = RunStatus.FAILED
                    self._last_run.error_message = type(exc).__name__
                    self._last_run.ended_at = datetime.now(timezone.utc)
                    if not self._defer_run_alerts:
                        self.finish_run_reporting(self._last_run)
                raise

    return wrapped


class FredPipeline:
    def __init__(
        self,
        config: PipelineConfig,
        *,
        client: SourceClient | None = None,
        clients: dict[str, SourceClient] | None = None,
        spark: Any = None,
        warehouse: Warehouse | None = None,
        persist_audit: bool = True,
        notify_transport: Any = None,
        alert_transport: Any = None,
        safe_errors: bool = False,
        plan_notifications: bool = True,
    ):
        self.config = config
        self.persist_audit = persist_audit
        self._safe_errors = safe_errors
        self._plan_notifications = plan_notifications
        # Per-source client cache. ``client`` (back-compat) seeds the default
        # "fred" source; ``clients`` supplies/overrides any source explicitly.
        # Anything not provided is built lazily from SOURCE_FACTORIES.
        self._clients: dict[str, SourceClient] = dict(clients or {})
        if client is not None:
            self._clients.setdefault("fred", client)
        self._provided_sources = set(self._clients)
        self._run_sessions: RunSessions | None = None
        self._ecb_sessions: RunSessions | None = None
        self._alert_sessions: RunSessions | None = None
        self._smtp_routes: dict[Any, Any] | None = None
        self._network_active = False
        self._notify_transport = notify_transport
        # Injectable so tests never touch a mailbox; None means the
        # transport named in config/alerting.yml (console by default).
        self._alert_transport = alert_transport
        self._stage_tracker: Any = None
        self._alert_sent = False
        self._last_alert_result = None
        self._defer_run_alerts = False
        self._last_run: EtlRun | None = None
        self._performance_store: Any = None
        self._last_performance_report: Any = None
        self._reporting_finished = False
        self._audit_persisted = False
        # Resolve the storage backend: explicit warehouse > Spark > None (dry run).
        if warehouse is not None:
            self.warehouse: Warehouse | None = warehouse
        elif spark is not None:
            self.warehouse = SparkWarehouse(config, spark)
        else:
            self.warehouse = None

    @property
    def client(self) -> SourceClient:
        """The default (FRED) source client. Kept for back-compat; per-series
        extraction goes through :meth:`_client_for`."""
        return self._client_for_source("fred")

    def _client_for_source(self, source: str) -> SourceClient:
        client = self._clients.get(source)
        if client is None:
            factory = SOURCE_FACTORIES.get(source)
            if factory is None:
                raise ValueError(
                    f"Unknown source {source!r}; known sources: "
                    f"{sorted(SOURCE_FACTORIES)}"
                )
            if self.config.network.mode != "env" and self._network_active:
                raise NetworkPreflightError(
                    f"{source.upper()} has no selected route for this run"
                )
            elif (
                source == "fred"
                and factory is _make_fred
                and self.config.network.mode != "env"
            ):
                raise NetworkPreflightError("FRED has no selected route for this run")
            else:
                client = self._make_source_client(source, factory)
            self._clients[source] = client
        return client

    def _make_source_client(self, source: str, factory: Any) -> SourceClient:
        if self._safe_errors and source == "fred" and factory is _make_fred:
            from fred_pipeline.economic_feed_client import EconomicFeedFredClient

            return _make_fred(self.config, client_class=EconomicFeedFredClient)
        return factory(self.config)

    def _error_detail(self, error: Exception) -> str:
        return type(error).__name__ if self._safe_errors else str(error)

    def _clear_source_run_caches(self) -> None:
        for client in self._clients.values():
            clear = getattr(client, "clear_run_cache", None)
            if callable(clear):
                clear()

    @contextmanager
    def _run_network(
        self,
        specs: list[SeriesSpec],
        *,
        include_calendar: bool = False,
        refresh_fomc: bool = False,
        include_ecb: bool = False,
        warehouse_available: bool | None = None,
    ):
        if self._network_active:
            yield
            return

        from fred_pipeline.governance.email_network import plan_alert_smtp

        if self.config.network.mode == "env":
            with span("startup.network", kind="stage"):
                self._smtp_routes = (
                    plan_alert_smtp(self.config.environment.value)
                    if self._plan_notifications
                    else None
                )
            self._network_active = True
            try:
                yield
            finally:
                self._network_active = False
                self._smtp_routes = None
            return

        selected = {(getattr(s, "source", "fred") or "fred").lower() for s in specs}
        calendar_may_fetch = (
            include_calendar
            and bool(specs)
            and (
                self.warehouse is not None
                if warehouse_available is None
                else warehouse_available
            )
        )
        candidates = selected - self._provided_sources
        if (
            calendar_may_fetch
            and self.config.fred_api_key
            and "fred" not in self._provided_sources
        ):
            candidates.add("fred")
        targets: dict[tuple[str, str, int], tuple[str, str, dict[str, str], bool]] = {}
        owned: dict[str, HTTPSource] = {}

        def register(
            url: str, label: str, headers: dict[str, str], required: bool
        ) -> None:
            origin = _origin(url)
            prior = targets.get(origin)
            if prior:
                targets[origin] = (prior[0], prior[1], prior[2], prior[3] or required)
            else:
                targets[origin] = (url, label, headers, required)

        for source in sorted(candidates):
            factory = SOURCE_FACTORIES.get(source)
            if factory is None:
                raise ValueError(
                    f"Unknown source {source!r}; known sources: {sorted(SOURCE_FACTORIES)}"
                )
            previous = self._clients.pop(source, None)
            if previous is not None and hasattr(previous, "_session"):
                previous._session.close()
            client = self._make_source_client(source, factory)
            if not isinstance(client, HTTPSource):
                self._clients[source] = client
                continue
            # Factories construct an unused default session; all managed I/O
            # is subsequently sent through the run-owned session pool.
            client._session.close()
            owned[source] = client
            headers = {
                k: v
                for k, v in client._request_headers().items()
                if k.lower() in {"user-agent", "accept"}
            }
            required = source in selected
            if isinstance(client, ISharesClient):
                urls = [
                    client.holdings_urls.get(s.series_id.strip().upper())
                    for s in specs
                    if (getattr(s, "source", "fred") or "fred").lower() == source
                ]
                for url in urls:
                    if url:
                        register(url, source.upper(), headers, required)
            else:
                register(client.base_url, source.upper(), headers, required)

        if calendar_may_fetch and refresh_fomc:
            from fred_pipeline.catalogs.fomc_calendar import (
                DEFAULT_USER_AGENT,
                FOMC_CALENDAR_URL,
            )

            register(
                FOMC_CALENDAR_URL, "FOMC", {"User-Agent": DEFAULT_USER_AGENT}, False
            )

        if include_ecb:
            register(
                f"{self.config.ecb_mid_base_url.rstrip('/')}/rss/mid.xml",
                "ECB MID",
                {"Accept": "application/xml, application/rss+xml, */*"},
                False,
            )

        from fred_pipeline.governance.email_network import alert_http_targets

        alert_targets = (
            alert_http_targets(self.config.environment.value)
            if self._plan_notifications
            else []
        )
        for url, label in alert_targets:
            register(url, label, {}, False)

        network_environment = dict(os.environ)

        def choose(target):
            url, label, headers, required = target
            try:
                return select_route(
                    self.config.network,
                    url,
                    label=label,
                    headers=headers,
                    environ=network_environment,
                )
            except NetworkPreflightError:
                if required:
                    raise
                log.warning(
                    "%s preflight failed; its optional refresh will be skipped", label
                )
                return None

        with (
            span("startup.network", kind="stage"),
            ThreadPoolExecutor(
                max_workers=self.config.network.max_parallel_targets
            ) as pool,
        ):
            futures = [
                submit_with_context(pool, choose, target) for target in targets.values()
            ]
            choices = [future.result() for future in futures]
        routes = {
            origin: route
            for origin, route in zip(targets, choices)
            if route is not None
        }
        for route in routes.values():
            log.info(
                "Startup connectivity selected %s route for %s",
                route.kind,
                route.origin[1],
            )
        sessions = RunSessions(routes)
        for source, client in owned.items():
            # An unavailable advisory FRED calendar must not escape via a
            # fresh, unmanaged client later in the run.
            if source == "fred" and _origin(client.base_url) not in routes:
                continue
            client._session = sessions
            self._clients[source] = client
        self._run_sessions = sessions
        ecb_route = (
            routes.get(_origin(self.config.ecb_mid_base_url)) if include_ecb else None
        )
        # Restrict MID to its configured origin even when other origins are in
        # the shared plan: RSS links must not borrow another source's route.
        self._ecb_sessions = RunSessions(ecb_route) if ecb_route else None
        self._alert_sessions = RunSessions(
            {
                _origin(url): routes[_origin(url)]
                for url, _ in alert_targets
                if _origin(url) in routes
            }
        )
        self._smtp_routes = (
            plan_alert_smtp(self.config.environment.value)
            if self._plan_notifications
            else None
        )
        self._network_active = True
        try:
            yield
        finally:
            for source in owned:
                self._clients.pop(source, None)
            self._run_sessions = None
            ecb_sessions = self._ecb_sessions
            self._ecb_sessions = None
            alert_sessions = self._alert_sessions
            self._alert_sessions = None
            self._smtp_routes = None
            self._network_active = False
            try:
                try:
                    if alert_sessions is not None:
                        alert_sessions.close()
                finally:
                    if ecb_sessions is not None:
                        ecb_sessions.close()
            finally:
                sessions.close()

    def _client_for(self, spec: SeriesSpec) -> SourceClient:
        return self._client_for_source(getattr(spec, "source", "fred") or "fred")

    # ---- run entrypoints ------------------------------------------------

    @performance_run
    def run_from_manifest(
        self,
        manifest_path: str,
        *,
        triggered_by: str = "",
        build_gold_layer: bool = True,
        series: list[str] | None = None,
        sources: list[str] | None = None,
        exclude_sources: list[str] | None = None,
        force_full: bool = False,
        skip_not_due: bool = True,
        refresh_fomc_calendar: bool = False,
    ) -> EtlRun:
        manifests = load_manifests(manifest_path)
        specs = all_series(manifests, active_only=True)
        if series:
            wanted = set(series)
            specs = [s for s in specs if s.series_id in wanted]
            missing = wanted - {s.series_id for s in specs}
            if missing:
                log.warning("Requested series not found/active: %s", sorted(missing))
        if sources:
            wanted_sources = {s.lower() for s in sources}
            specs = [
                s
                for s in specs
                if (getattr(s, "source", "fred") or "fred").lower() in wanted_sources
            ]
        if exclude_sources:
            blocked_sources = {s.lower() for s in exclude_sources}
            specs = [
                s
                for s in specs
                if (getattr(s, "source", "fred") or "fred").lower()
                not in blocked_sources
            ]
        log.info("Loaded %d active series from %s", len(specs), manifest_path)
        with self._run_network(
            specs, include_calendar=build_gold_layer, refresh_fomc=refresh_fomc_calendar
        ):
            if self.warehouse is not None:
                try:
                    self.warehouse.sync_meta(manifests)
                    log.info("Synced %d series to meta layer", len(specs))
                except Exception:
                    log.exception("Meta sync failed (continuing)")
            return self.run(
                specs,
                manifest_path=manifest_path,
                triggered_by=triggered_by,
                build_gold_layer=build_gold_layer,
                force_full=force_full,
                skip_not_due=skip_not_due,
                refresh_fomc_calendar=refresh_fomc_calendar,
            )

    @performance_run
    @timed("FredPipeline.run", collect=False)
    @_with_run_network
    def run(
        self,
        specs: Iterable[SeriesSpec],
        *,
        manifest_path: str = "",
        triggered_by: str = "",
        build_gold_layer: bool = True,
        force_full: bool = False,
        skip_not_due: bool = True,
        refresh_fomc_calendar: bool = False,
    ) -> EtlRun:
        specs = list(specs)
        self._alert_sent = False
        self._last_alert_result = None
        self._reporting_finished = False
        self._last_performance_report = None
        self._audit_persisted = False
        self._clear_source_run_caches()
        performance = current_performance()
        run = EtlRun(
            **({"run_id": performance.run_id} if performance is not None else {}),
            environment=self.config.environment.value,
            manifest_path=manifest_path,
            triggered_by=triggered_by,
        )
        log.info("Starting run %s (%d series)", run.run_id, len(specs))

        # Stage tracking runs alongside the audit trail, not instead of it.
        # EtlRun.status reflects SERIES outcomes; the tracker records whether
        # each PHASE did its job, which is a different question -- a run can
        # ingest every series cleanly and still fail to rebuild Gold.
        from fred_pipeline.governance.stages import RunStageTracker

        tracker = RunStageTracker()
        self._stage_tracker = tracker
        self._last_run = run
        self._configure_performance(
            specs,
            force_full=force_full,
            skip_not_due=skip_not_due,
            build_gold_layer=build_gold_layer,
            refresh_fomc=refresh_fomc_calendar,
        )

        # Phase 1 (sequential): decide each series' load window. This reads the
        # warehouse (one SQLite/Delta connection), so it must not run
        # concurrently with itself or with later writes. Series audit rows are
        # opened in manifest order so the final run object stays deterministic
        # even though extraction finishes out of order.
        with tracker.stage("plan") as stage:
            specs, series_runs, skipped_count = self._partition_by_due_date(
                specs, run, force_full=force_full, skip_not_due=skip_not_due
            )
            run.series_total = len(run.series_runs)
            run.series_skipped_not_due = skipped_count
            plans = [self._plan_extract(spec, force_full=force_full) for spec in specs]
            work_items = list(zip(specs, plans, series_runs))
            stage.detail["series_planned"] = len(work_items)
            stage.detail["series_skipped_not_due"] = skipped_count
            if performance is not None:
                performance.metadata["due_series"] = len(work_items)
                performance.metadata["load_mix"] = {
                    name: sum(load_type == name for _, load_type in plans)
                    for name in sorted({load_type for _, load_type in plans})
                }

        # Phase 2/3 (source-aware extraction): network-bound fetches run in
        # per-source pools. Legacy mode writes each completion immediately;
        # Spec014's opt-in batch mode retains outcomes and writes each data
        # layer once after every future finishes.
        # A hard extraction failure still propagates (callers rely on it),
        # but the alert goes out first -- an operator must hear about the
        # run that died, not just the ones that finished.
        try:
            with tracker.stage("extract") as extract_stage:
                grouped: dict[
                    str, list[tuple[int, SeriesSpec, tuple[str | None, str]]]
                ] = defaultdict(list)
                for idx, (spec, plan) in enumerate(zip(specs, plans)):
                    grouped[(getattr(spec, "source", "fred") or "fred").lower()].append(
                        (idx, spec, plan)
                    )
                for source in grouped:
                    if source in self._clients or source in SOURCE_FACTORIES:
                        self._client_for_source(
                            source
                        )  # build clients before threads race
                pools: list[ThreadPoolExecutor] = []
                futures = {}
                completed = 0
                batched = self.config.persistence_write_mode == "run_batched"
                buffered: list[tuple[int, BufferedSeriesOutcome]] = []
                buffered_bytes = 0
                try:
                    for source, items in grouped.items():
                        workers = _extract_workers_for_source(self.config, source)
                        pool = ThreadPoolExecutor(
                            max_workers=workers,
                            thread_name_prefix=f"{source}-extract",
                        )
                        pools.append(pool)
                        log.info(
                            "Submitted %d %s series (%d workers, %d rpm)",
                            len(items),
                            source,
                            workers,
                            _rate_limit_for_source(self.config, source),
                        )
                        for idx, spec, plan in items:
                            futures[
                                submit_with_context(
                                    pool,
                                    self._safe_extract,
                                    spec,
                                    plan,
                                    queue_name="extract.queue_wait",
                                    queue_attributes={
                                        "source": source,
                                        "series_id": spec.series_id,
                                    },
                                )
                            ] = idx

                    for fut in as_completed(futures):
                        idx = futures[fut]
                        spec, (_observation_start, load_type), sr = work_items[idx]
                        outcome = fut.result()
                        if batched:
                            materialized = self._materialize_series(
                                run, spec, load_type, outcome, series_run=sr
                            )
                            if materialized is not None:
                                buffered_bytes += self._buffered_outcome_bytes(
                                    materialized
                                )
                                if (
                                    buffered_bytes
                                    > self.config.persistence_batch_max_buffer_bytes
                                ):
                                    raise BatchBufferLimitExceeded(
                                        "run-batched persistence buffer exceeded "
                                        f"persistence_batch_max_buffer_bytes="
                                        f"{self.config.persistence_batch_max_buffer_bytes}; "
                                        "rerun with persistence_write_mode=per_series "
                                        "or increase the configured limit"
                                    )
                                buffered.append((idx, materialized))
                        else:
                            self._finish_series(
                                run, spec, load_type, outcome, series_run=sr
                            )
                        completed += 1
                        performance = current_performance()
                        if performance is not None:
                            performance.flush(force=False)
                        self._update_run_progress(run, total=len(specs))
                        if not batched:
                            self._persist_incremental_audit(run, sr)
                        if (
                            completed == len(futures)
                            or completed % 25 == 0
                            or sr.status == RunStatus.FAILED
                        ):
                            log.info(
                                "Run %s progress: %d/%d completed (%d ok / %d failed)",
                                run.run_id,
                                completed,
                                len(futures),
                                run.series_succeeded,
                                run.series_failed,
                            )
                except BaseException:
                    for fut in futures:
                        fut.cancel()
                    for pool in pools:
                        pool.shutdown(wait=False, cancel_futures=True)
                    raise
                else:
                    for pool in pools:
                        pool.shutdown(wait=True)
                if batched:
                    self._flush_batched_outcomes(
                        run,
                        [
                            outcome
                            for _, outcome in sorted(buffered, key=lambda item: item[0])
                        ],
                    )
                    self._update_run_progress(run, total=len(specs))
                extract_stage.detail["series_succeeded"] = run.series_succeeded
                extract_stage.detail["series_failed"] = run.series_failed
                extract_stage.detail["sources"] = ", ".join(sorted(grouped))
        except BaseException:
            raise
        finally:
            self._clear_source_run_caches()

        run.finalize()

        # Gold: swallow=True keeps the historical behaviour (a Gold failure does
        # not abort a run whose ingestion succeeded) but the failure is now
        # RECORDED rather than only logged, so the run summary can say so.
        if build_gold_layer and run.series_succeeded > 0 and self.warehouse is not None:
            # Before Gold, because Gold reads config/fomc.yml: a refresh has to
            # land first, and a calendar that cannot support the FOMC tables
            # should be on the record BEFORE they silently come out empty.
            self._check_fomc_calendar(tracker, refresh=refresh_fomc_calendar)
            with tracker.stage("gold", swallow=True) as stage:
                result = self.warehouse.build_gold()
                if isinstance(result, dict):
                    stage.detail["tables_built"] = len(result)
                    not_ok = {k: v for k, v in result.items() if v != "ok"}
                    if not_ok:
                        stage.detail["tables_not_ok"] = ", ".join(sorted(not_ok))
                log.info("Gold layer refreshed for run %s", run.run_id)
            gold_stage = tracker.get("gold")
            if gold_stage is not None and gold_stage.error_message:
                # log.exception() needs a *live* exception context; by this
                # point tracker.stage(swallow=True) has already caught and
                # exited, so sys.exc_info() is empty and log.exception() would
                # print "NoneType: None" instead of the real error. Log the
                # type/message the tracker already captured instead.
                log.error(
                    "Gold refresh failed for run %s: %s: %s",
                    run.run_id,
                    gold_stage.error_type,
                    gold_stage.error_message,
                )
            elif gold_stage is not None and gold_stage.detail.get("tables_not_ok"):
                tracker.warn(
                    "gold",
                    f"tables not ok: {gold_stage.detail['tables_not_ok']}",
                )
        elif not build_gold_layer:
            tracker.skip("gold", "build_gold_layer=False")
            tracker.skip("fomc_calendar", "gold layer not built")
        elif self.warehouse is None:
            tracker.skip("gold", "no warehouse (dry run)")
            tracker.skip("fomc_calendar", "gold layer not built")
        else:
            tracker.skip("gold", "no series succeeded")
            tracker.skip("fomc_calendar", "gold layer not built")

        if build_gold_layer and self.warehouse is not None:
            with tracker.stage("release_calendar", swallow=True):
                self._refresh_release_calendar(run)
        else:
            tracker.skip("release_calendar", "gold layer not built")

        run.finalize()  # End of processing, including Gold and both calendars.
        with tracker.stage("persist", swallow=True) as stage:
            self._persist_run(run)
            stage.detail["series_rows"] = len(run.series_runs)

        if not self._defer_run_alerts:
            self.finish_run_reporting(run)
        log.info(
            "Run %s finished: %s (%d ok / %d failed)",
            run.run_id,
            run.status.value,
            run.series_succeeded,
            run.series_failed,
        )
        return run

    def _check_fomc_calendar(self, tracker: Any, *, refresh: bool) -> None:
        """Record whether config/fomc.yml can support the FOMC Gold tables.

        Never lets a calendar problem stop the run (``swallow=True``): at worst
        the FOMC tables are empty, which is exactly what this stage makes
        visible instead of leaving silent.
        """
        from fred_pipeline.governance.fomc_calendar_check import (
            FAIL,
            WARN,
            FOMCCalendarError,
            check_fomc_calendar,
        )

        result = None
        with tracker.stage("fomc_calendar", swallow=True) as stage:
            kwargs: dict[str, Any] = {"refresh": refresh}
            if refresh and self._run_sessions is not None:
                from fred_pipeline.catalogs.fomc_calendar import (
                    fetch_calendar_html_requests,
                )

                def managed_fetch(*, backend: str, timeout_seconds: int) -> str:
                    if backend != "requests":
                        raise ValueError(
                            "managed FOMC refresh requires the Requests backend"
                        )
                    return fetch_calendar_html_requests(
                        timeout_seconds=timeout_seconds, session=self._run_sessions
                    )

                kwargs["fetch"] = managed_fetch
            result = check_fomc_calendar(**kwargs)
            stage.detail.update(result.detail())
            for message in result.messages:
                log.warning("%s", message)
            if result.status == FAIL:
                raise FOMCCalendarError(" | ".join(result.messages))
        if result is not None and result.status == WARN:
            tracker.warn("fomc_calendar", " | ".join(result.messages))

    def _configure_performance(self, specs: list[SeriesSpec], **settings: Any) -> None:
        performance = current_performance()
        self._performance_store = None
        if performance is None:
            return
        import hashlib
        import json
        from fred_pipeline.performance import code_revision

        sources = sorted({spec.source for spec in specs})
        import os
        from fred_pipeline.io.local_store import _MAX_WORKERS_OVERRIDE

        performance.metadata.setdefault("entrypoint", "library")
        performance.metadata.update(
            {
                "backend": type(self.warehouse).__name__
                if self.warehouse is not None
                else "memory",
                "selection": hashlib.sha256(
                    json.dumps(
                        sorted(
                            (s.source, s.series_id, s.frequency, s.vintage_enabled)
                            for s in specs
                        )
                    ).encode()
                ).hexdigest(),
                "sources": sources,
                "series_selected": len(specs),
                "workers": {
                    s: _extract_workers_for_source(self.config, s) for s in sources
                },
                "rate_limits": {
                    s: _rate_limit_for_source(self.config, s) for s in sources
                },
                "write_mode": self.config.persistence_write_mode,
                "gold_workers": _MAX_WORKERS_OVERRIDE or os.cpu_count(),
                "restate_last_n": self.config.restate_last_n,
                "revision": code_revision(),
                **settings,
            }
        )
        if (
            self.persist_audit
            and self.warehouse is not None
            and (
                hasattr(self.warehouse, "_insert")
                or getattr(self.warehouse, "spark", None) is not None
            )
        ):
            try:
                from fred_pipeline.performance_store import PerformanceStore

                self._performance_store = PerformanceStore(self.warehouse)
                if self._performance_store.spark is not None:
                    performance.flush_batch_size = 512
                    performance.flush_interval_seconds = 30
                performance.attach_sink(self._performance_store.write_spans)
                self._performance_store.save(performance)
            except Exception:
                performance.telemetry_errors.add("storage")

    def finish_run_reporting(self, run: EtlRun) -> None:
        """Freeze processing once, then render/deliver and audit delivery separately."""
        if self._reporting_finished:
            return
        self._reporting_finished = True
        performance = current_performance()
        tracker = self._stage_tracker
        run.ended_at = datetime.now(timezone.utc)
        if not self._audit_persisted or self._defer_run_alerts:
            with tracker.stage("persist", swallow=True):
                self._persist_run(run)
        from fred_pipeline.governance.stages import overall_verdict

        verdict, reason = overall_verdict(
            tracker.records(),
            series_total=run.series_total,
            series_failed=run.series_failed,
            required_stages=tracker.required_stages,
        )
        if performance is not None:
            import math

            performance.metadata["row_volume_band"] = int(
                math.log2(
                    max(1, sum(s.observations_extracted for s in run.series_runs))
                )
            )
            gold_stage = tracker.get("gold")
            performance.metadata["gold_tables"] = (
                gold_stage.detail.get("tables_built", 0)
                if gold_stage is not None
                else 0
            )
            try:
                if self._performance_store is not None:
                    performance.baseline = self._performance_store.baseline(performance)
            except Exception:
                performance.telemetry_errors.add("baseline")
            self._last_performance_report = performance.finish(verdict)
            try:
                from fred_pipeline.governance.email_report import (
                    build_summary,
                    render_html,
                )

                with span("report.render"):
                    summary = build_summary(
                        run,
                        tracker.records(),
                        verdict=verdict,
                        reason=reason,
                        environment=self.config.environment.value,
                        performance=self._last_performance_report,
                    )
                    performance.write_artifact("html", render_html(summary))
            except Exception:
                performance.telemetry_errors.add("rendering")
        with span("report.delivery"):
            pending_ecb_alert = getattr(self, "_pending_ecb_alert", None)
            if callable(pending_ecb_alert):
                with span("report.ecb_delivery"):
                    try:
                        pending_ecb_alert()
                    except Exception:
                        log.warning("Deferred ECB health delivery failed")
                self._pending_ecb_alert = None
            self._notify(run)
            self._send_run_alert(run, tracker)
        if performance is not None:
            delivery = {
                key: getattr(self._last_alert_result, key, None)
                for key in ("status", "category", "correlation_id")
            }
            performance.flush()
            try:
                if self._performance_store is not None:
                    self._performance_store.save(performance, delivery=delivery)
            except Exception:
                performance.telemetry_errors.add("storage")
            self._last_performance_report = performance.finish()
            try:
                from fred_pipeline.governance.email_report import (
                    build_summary,
                    render_html,
                )

                summary = build_summary(
                    run,
                    tracker.records(),
                    verdict=verdict,
                    reason=reason,
                    environment=self.config.environment.value,
                    performance=self._last_performance_report,
                )
                performance.write_artifact("html", render_html(summary))
            except Exception:
                performance.telemetry_errors.add("rendering")

    def _send_run_alert(self, run: EtlRun, tracker: Any) -> None:
        """Email the stage summary (config/alerting.yml).

        Complements ``_notify``'s webhook rather than replacing it: the webhook
        answers "did the run fail", this answers "which stage, and was the run
        ultimately a success" — including the case where every series ingested
        but the Gold rebuild did not.

        Never raises. An alerting problem must not turn a good run into a bad
        one, and :func:`send_run_alert` already logs the summary via the console
        transport when no mailbox is configured.
        """
        if getattr(self, "_alert_sent", False):
            return
        self._alert_sent = True
        try:
            from fred_pipeline.governance.alerting import send_run_alert_result

            self._last_alert_result = send_run_alert_result(
                run,
                tracker,
                environment=self.config.environment.value,
                transport=self._alert_transport,
                http_client=self._alert_sessions,
                smtp_routes=self._smtp_routes,
                performance=self._last_performance_report,
            )
        except Exception:  # never let alerting fail a run
            log.exception("Run alert step failed for run %s", run.run_id)

    def _notify(self, run: EtlRun) -> None:
        from fred_pipeline import notify

        try:
            notify.send_notification(
                run,
                webhook_url=self.config.alert_webhook_url,
                notify_on=self.config.notify_on,
                environment=self.config.environment.value,
                transport=self._notify_transport,
            )
        except Exception:  # never let notification issues fail a run
            log.exception("Notification step failed for run %s", run.run_id)

    def _refresh_release_calendar(self, run: EtlRun) -> None:
        """Refresh ``gold.release_calendar`` (terminal module CAL).

        Unlike every Gold table built from already-warehoused Silver data,
        release *dates* are forward-looking metadata with nothing to derive
        from in storage, so this fetches live from FRED and writes directly
        — the only place in the pipeline a Gold table is populated outside
        ``build_gold()``. Failure here must not fail the run.

        Fetches **per curated release_id** (the singular ``release/dates``
        endpoint, scoped server-side) rather than one unfiltered
        ``releases/dates`` call across all ~300 FRED releases. FRED doesn't
        support filtering the plural endpoint by ``release_id`` server-side,
        so the unfiltered form has to fetch and paginate the entire global
        calendar and filter client-side — confirmed live to take minutes
        (offset-based pagination degrades sharply past the first page) even
        though only ~10 releases are ever kept. Looping per release_id is a
        few fast, independent calls instead of one slow one; a single
        release_id failing (network blip, since-removed release) is logged
        and skipped rather than losing the whole calendar.
        """
        try:
            from datetime import datetime, timedelta, timezone

            from fred_pipeline.gold_config.release_calendar_config import (
                load_release_calendar_config,
            )
            from fred_pipeline.writer.terminal_views import compute_release_calendar

            today = datetime.now(timezone.utc).date()
            fred_client = self._client_for_source("fred")
            cfg = load_release_calendar_config()

            release_dates: list[dict[str, Any]] = []
            for entry in cfg:
                try:
                    release_dates.extend(
                        fred_client.get_release_dates(
                            release_id=entry.release_id,
                            realtime_start=today.isoformat(),
                            realtime_end=(today + timedelta(days=120)).isoformat(),
                        )
                    )
                except Exception:
                    if self._stage_tracker is not None:
                        self._stage_tracker.warn(
                            "release_calendar",
                            f"release {entry.release_id} fetch failed",
                        )
                    log.exception(
                        "Release dates fetch failed for release_id %s (run %s)",
                        entry.release_id,
                        run.run_id,
                    )

            rows = compute_release_calendar(release_dates, cfg, as_of=today)
            self.warehouse.write_release_calendar(rows)
            log.info(
                "Release calendar refreshed for run %s (%d rows)",
                run.run_id,
                len(rows),
            )
        except Exception as exc:
            if self._stage_tracker is not None:
                record = self._stage_tracker.get("release_calendar")
                if record is not None:
                    from fred_pipeline.governance.stages import StageStatus

                    record.status = StageStatus.FAILED
                    record.error_type = type(exc).__name__
                    record.error_message = "Release calendar refresh failed"
            set_span_outcome("failed")
            log.exception("Release calendar refresh failed for run %s", run.run_id)

    # ---- per-series -----------------------------------------------------

    def _safe_extract(self, spec: SeriesSpec, plan: tuple[str | None, str]) -> Any:
        """Run on the thread pool: never raises, so one series' network failure
        can't sink the whole batch or short-circuit ``pool.map``. Returns the
        raw payload, or the caught exception for phase 3 to record.
        """
        observation_start, _load_type = plan
        try:
            return self._extract(spec, observation_start=observation_start)
        except Exception as exc:  # noqa: BLE001 - isolate per-series failures
            return exc

    @timed(
        "persist.series",
        log_completion=False,
        attributes=lambda self, run, spec, *_a, **_k: {
            "source": spec.source,
            "series_id": spec.series_id,
        },
    )
    def _finish_series(
        self,
        run: EtlRun,
        spec: SeriesSpec,
        load_type: str,
        outcome: Any,
        *,
        series_run: Any = None,
    ) -> None:
        materialized = self._materialize_series(
            run, spec, load_type, outcome, series_run=series_run
        )
        if materialized is None:
            return
        sr = materialized.series_run
        try:
            bronze_written = 0
            silver_merged = 0
            if self.warehouse is not None:
                bronze_written = self.warehouse.write_bronze([materialized.bronze_row])
                if materialized.report.passed:
                    silver_merged = self.warehouse.merge_silver(
                        materialized.silver_rows
                    )
                if self.persist_audit:
                    self.warehouse.persist_dq(run.run_id, materialized.report)
            self._complete_materialized_series(
                materialized,
                bronze_written=bronze_written,
                silver_merged=silver_merged,
            )
        except Exception as exc:  # isolate per-series failures in legacy mode
            set_span_outcome("failed")
            sr.complete(RunStatus.FAILED, error_message=self._error_detail(exc))
            log.exception(
                "Series %s failed", spec.series_id, exc_info=not self._safe_errors
            )

    @timed(
        "extract.materialize",
        log_completion=False,
        attributes=lambda self, run, spec, *_a, **_k: {
            "source": spec.source,
            "series_id": spec.series_id,
        },
    )
    def _materialize_series(
        self,
        run: EtlRun,
        spec: SeriesSpec,
        load_type: str,
        outcome: Any,
        *,
        series_run: Any = None,
    ) -> BufferedSeriesOutcome | None:
        """Normalize and validate one series without writing a warehouse."""
        sr = series_run or run.start_series(
            spec.series_id, load_type=spec.load_type.value
        )
        sr.load_type = load_type
        try:
            if isinstance(outcome, Exception):
                raise outcome
            payload = outcome
            source = getattr(spec, "source", "fred") or "fred"
            # Bronze and every derived Silver row describe one observed pull;
            # share its capture timestamp so replay can reconstruct the same
            # captured-as-of history instead of inventing a new clock time.
            captured_at = datetime.now(timezone.utc).isoformat()

            silver_rows = self._normalize(
                spec, payload, run_id=run.run_id, ingested_at=captured_at
            )
            # Count from normalized rows so the metric is source-agnostic (BLS
            # nests observations under Results.series[].data, not a top-level key).
            observations_extracted = len(silver_rows)
            with span("extract.serialize", source=source, series_id=spec.series_id):
                bronze_row = build_bronze_row(
                    spec.series_id,
                    self._observations_endpoint(spec),
                    payload,
                    run_id=run.run_id,
                    source=source,
                    observation_count=observations_extracted,
                    ingested_at=captured_at,
                )
            with span(
                "extract.quality", source=source, series_id=spec.series_id
            ) as measurement:
                report = run_quality_checks(
                    spec.series_id,
                    silver_rows,
                    profile=spec.validation_profile,
                    frequency=spec.frequency,
                    min_value=spec.min_value,
                    max_value=spec.max_value,
                )
                if not report.passed:
                    measurement.outcome("failed")
            return BufferedSeriesOutcome(
                series_run=sr,
                bronze_row=bronze_row,
                silver_rows=silver_rows,
                report=report,
                observations_extracted=observations_extracted,
            )
        except Exception as exc:  # isolate per-series failures
            set_span_outcome("failed")
            sr.complete(RunStatus.FAILED, error_message=self._error_detail(exc))
            log.exception(
                "Series %s failed", spec.series_id, exc_info=not self._safe_errors
            )
            return None

    def _complete_materialized_series(
        self,
        materialized: BufferedSeriesOutcome,
        *,
        bronze_written: int,
        silver_merged: int,
    ) -> None:
        sr = materialized.series_run
        if materialized.report.passed:
            sr.complete(
                RunStatus.SUCCEEDED,
                observations_extracted=materialized.observations_extracted,
                rows_written_bronze=bronze_written,
                rows_merged_silver=silver_merged,
                dq_passed=True,
            )
            return
        msgs = "; ".join(f.message for f in materialized.report.failures)
        sr.complete(
            RunStatus.FAILED,
            observations_extracted=materialized.observations_extracted,
            rows_written_bronze=bronze_written,
            dq_passed=False,
            error_message=f"Data quality failed: {msgs}",
        )
        log.warning("DQ failed for %s: %s", sr.series_id, msgs)

    @staticmethod
    def _buffered_outcome_bytes(materialized: BufferedSeriesOutcome) -> int:
        """Conservative serialized-size estimate for the in-memory run buffer."""
        value = {
            "bronze": materialized.bronze_row,
            "silver": materialized.silver_rows,
            "dq": [
                {
                    "check": result.check,
                    "message": result.message,
                    "metric_value": result.metric_value,
                    "passed": result.passed,
                    "severity": result.severity.value,
                }
                for result in materialized.report.results
            ],
        }
        return len(json.dumps(value, default=str, sort_keys=True).encode("utf-8"))

    def _flush_batched_outcomes(
        self, run: EtlRun, outcomes: list[BufferedSeriesOutcome]
    ) -> None:
        """Persist one raw, cleaned, and DQ batch after all series finish."""
        # Extraction/normalization failures are completed in
        # ``_materialize_series`` and therefore never enter this collection.
        # In particular, do not turn an all-failed extraction run into an
        # accidental empty Delta/SQL write.
        if not outcomes:
            return
        if self.warehouse is None:
            for materialized in outcomes:
                self._complete_materialized_series(
                    materialized, bronze_written=0, silver_merged=0
                )
            return

        bronze_written = 0
        silver_persisted = False
        phase = "raw"
        try:
            bronze_rows = [materialized.bronze_row for materialized in outcomes]
            bronze_written = self.warehouse.write_bronze(bronze_rows)

            phase = "cleaned"
            silver_rows = [
                row
                for materialized in outcomes
                if materialized.report.passed
                for row in materialized.silver_rows
            ]
            if silver_rows:
                self.warehouse.merge_silver(silver_rows)
                silver_persisted = True

            phase = "quality"
            if self.persist_audit:
                persist_reports = getattr(self.warehouse, "persist_dq_reports", None)
                if not callable(persist_reports):
                    raise RuntimeError(
                        f"{type(self.warehouse).__name__} must implement "
                        "persist_dq_reports for persistence_write_mode=run_batched"
                    )
                persist_reports(
                    run.run_id, [materialized.report for materialized in outcomes]
                )

            for materialized in outcomes:
                self._complete_materialized_series(
                    materialized,
                    bronze_written=1 if bronze_written else 0,
                    silver_merged=(
                        len(materialized.silver_rows)
                        if silver_persisted and materialized.report.passed
                        else 0
                    ),
                )
        except Exception as exc:
            # A batch phase is intentionally all-or-nothing from the
            # orchestration point of view: do not leave any materialized
            # series RUNNING simply because a shared writer failed.  Preserve
            # the data-layer counts that were durably reached before the
            # failure, then best-effort persist that failure audit below.
            for materialized in outcomes:
                materialized.series_run.complete(
                    RunStatus.FAILED,
                    observations_extracted=materialized.observations_extracted,
                    rows_written_bronze=1 if bronze_written else 0,
                    rows_merged_silver=(
                        len(materialized.silver_rows)
                        if silver_persisted and materialized.report.passed
                        else 0
                    ),
                    dq_passed=materialized.report.passed,
                    error_message=f"Batch {phase} persistence failed: {self._error_detail(exc)}",
                )
            run.finalize()
            self._persist_run(run)
            log.exception(
                "Run-batched %s persistence failed",
                phase,
                exc_info=not self._safe_errors,
            )
            raise

    def _update_run_progress(self, run: EtlRun, *, total: int) -> None:
        run.series_total = total
        run.series_succeeded = sum(
            1 for s in run.series_runs if s.status == RunStatus.SUCCEEDED
        )
        run.series_failed = sum(
            1 for s in run.series_runs if s.status == RunStatus.FAILED
        )
        run.status = RunStatus.RUNNING

    def _persist_incremental_audit(self, run: EtlRun, series_run: Any) -> None:
        if not (self.persist_audit and self.warehouse is not None):
            return
        if not getattr(self.warehouse, "supports_incremental_audit", False):
            return
        try:
            persist_run_state = self.warehouse.persist_run_state
            persist_series_run = self.warehouse.persist_series_run
            persist_run_state(run)
            persist_series_run(series_run)
        except Exception:
            log.exception(
                "Failed to persist incremental audit for run %s series %s",
                run.run_id,
                series_run.series_id,
                exc_info=not self._safe_errors,
            )

    def _partition_by_due_date(
        self,
        specs: list[SeriesSpec],
        run: EtlRun,
        *,
        force_full: bool,
        skip_not_due: bool,
    ) -> tuple[list[SeriesSpec], list[EtlSeriesRun], int]:
        """Open one audit row per spec, in manifest order, then split into
        (specs actually due this run, their matching series_runs, skipped
        count) -- spec007's due-date gating. A skipped series still gets an
        audit row (status SKIPPED_NOT_DUE), never a silent drop from
        ``run.series_runs``; the caller reassigns its own ``specs`` to the
        first return value so every later stage (extraction, progress
        counts) only ever sees series that are actually running this pass.

        Gating (``skip_not_due``) defaults on as of 2026-09-14 -- spec007's
        real extraction-timing benchmark showed ~59% wall-clock savings on
        a sample, concentrated entirely in monthly/quarterly/annual series
        -- and can be disabled per-call or via CLI ``--no-skip-not-due``.
        ``force_full`` always bypasses it entirely regardless -- ``--full``
        already means "stop being clever, just pull everything."
        """
        gate_active = skip_not_due and not force_full
        last_ingested = self._last_ingested_at_by_series() if gate_active else {}
        now = datetime.now(timezone.utc)
        latest_getter = getattr(self.warehouse, "latest_observation_dates", None)
        fred_ids = [spec.series_id for spec in specs if spec.source == "fred"]
        latest_periods = (
            latest_getter(fred_ids)
            if gate_active and fred_ids and callable(latest_getter)
            else {}
        )

        due_specs: list[SeriesSpec] = []
        series_runs: list[EtlSeriesRun] = []
        skipped = 0
        for spec in specs:
            sr = run.start_series(spec.series_id, load_type=spec.load_type.value)
            if gate_active and not _series_is_due(
                spec.expected_update_frequency,
                last_ingested.get(spec.series_id),
                now,
                latest_period=latest_periods.get(spec.series_id)
                if spec.source == "fred"
                else None,
                observation_frequency=spec.frequency,
            ):
                sr.complete(RunStatus.SKIPPED_NOT_DUE)
                skipped += 1
                continue
            due_specs.append(spec)
            series_runs.append(sr)
        return due_specs, series_runs, skipped

    def _last_ingested_at_by_series(self) -> dict[str, str]:
        if self.warehouse is None:
            return {}
        getter = getattr(self.warehouse, "last_ingested_at_by_series", None)
        if not callable(getter):
            log.warning(
                "skip_not_due requested but %s has no last_ingested_at_by_series; "
                "due-date gating disabled for this run (every series stays due)",
                type(self.warehouse).__name__,
            )
            return {}
        return getter()

    def _plan_extract(
        self, spec: SeriesSpec, *, force_full: bool = False
    ) -> tuple[str | None, str]:
        """Decide the load window for a series.

        Returns ``(observation_start, effective_load_type)``. A series with no
        data yet (or ``load_type: full``, ``force_full``, or a dry run with no
        backend) is loaded in full (``observation_start=None``). Otherwise only
        the last N observations are re-pulled and MERGEd, restating recent
        revisions.
        """
        if force_full or spec.load_type == LoadType.FULL or self.warehouse is None:
            return None, "full"
        n = spec.restate_records or self.config.restate_last_n
        watermark_series_id = spec.series_id
        if (getattr(spec, "source", "fred") or "fred").lower() == "tiingo":
            # Tiingo manifests use the bare ticker, but Silver stores exploded
            # scalar fields. Use adjClose as the date watermark for incremental
            # reruns so an already-priced ticker does not refetch full history.
            watermark_series_id = f"{spec.series_id.partition(':')[0]}:adjClose"
        start = self.warehouse.restate_start(watermark_series_id, n)
        if start is None:
            return None, "full"  # first load: series not in the warehouse yet
        return start, f"restate_last_{n}"

    @timed(
        "extract.fetch",
        log_completion=False,
        attributes=lambda self, spec, **_k: {
            "source": spec.source,
            "series_id": spec.series_id,
        },
    )
    def _extract(
        self, spec: SeriesSpec, *, observation_start: str | None = None
    ) -> dict[str, Any]:
        client = self._client_for(spec)
        # Complete-history mode: batch all vintages under FRED's cap. Only
        # sources that support it (FRED) expose get_observations_all_vintages.
        if (
            spec.vintage_enabled
            and self.config.complete_vintage_history
            and hasattr(client, "get_observations_all_vintages")
        ):
            return client.get_observations_all_vintages(
                spec.series_id, observation_start=observation_start
            )
        kwargs: dict[str, Any] = {}
        if spec.vintage_enabled:
            kwargs["realtime_start"] = FULL_VINTAGE_START
            kwargs["realtime_end"] = FULL_VINTAGE_END
        if observation_start:
            kwargs["observation_start"] = observation_start
        return client.get_observations(spec.series_id, **kwargs)

    def _observations_endpoint(self, spec: SeriesSpec) -> str:
        """The upstream endpoint used for this series, for Bronze lineage.

        Clients advertise it via ``observations_endpoint``; lightweight test
        doubles that don't fall back to the FRED path.
        """
        client = self._client_for(spec)
        fn = getattr(client, "observations_endpoint", None)
        return fn(spec.series_id) if fn else "series/observations"

    @timed(
        "extract.normalize",
        log_completion=False,
        attributes=lambda self, spec, *_a, **_k: {
            "source": spec.source,
            "series_id": spec.series_id,
        },
        count_result="rows",
    )
    def _normalize(
        self,
        spec: SeriesSpec,
        payload: dict[str, Any],
        *,
        run_id: str,
        ingested_at: str | None = None,
    ) -> list[dict[str, Any]]:
        """Map a raw payload into revision-numbered silver rows.

        Normalization is delegated to the spec's source client (each source
        knows its own response shape); revision numbering is applied uniformly
        here so it stays source-agnostic. Clients that predate the ``normalize``
        contract (e.g. lightweight test doubles) fall back to the FRED
        normalizer.
        """
        client = self._client_for(spec)
        source = getattr(spec, "source", "fred") or "fred"
        normalize = getattr(client, "normalize", None)
        if normalize is not None:
            rows = normalize(
                spec.series_id,
                payload,
                run_id=run_id,
                track_vintage=spec.vintage_enabled,
                source=source,
            )
        else:
            rows = normalize_observations(
                spec.series_id,
                payload,
                run_id=run_id,
                track_vintage=spec.vintage_enabled,
                source=source,
            )
        for row in rows:
            row["ingested_at"] = ingested_at or row.get("ingested_at")
        return assign_revision_numbers(rows)

    # ---- audit persistence ----------------------------------------------

    def _persist_run(self, run: EtlRun) -> None:
        if not (self.persist_audit and self.warehouse is not None):
            return
        try:
            self.warehouse.persist_run(run)
            self._audit_persisted = True
        except Exception:
            set_span_outcome("failed")
            if self._stage_tracker is not None:
                record = self._stage_tracker.get("persist")
                if record is not None:
                    from fred_pipeline.governance.stages import StageStatus

                    record.status = StageStatus.FAILED
                    record.error_type = "AuditPersistenceError"
            log.exception(
                "Failed to persist audit records for run %s",
                run.run_id,
                exc_info=not self._safe_errors,
            )


@performance_run
@timed("run_pipeline", collect=False)
def run_pipeline(
    environment: str = "dev",
    manifest_path: str = "manifests",
    *,
    fred_api_key: str | None = None,
    dbutils: Any = None,
    spark: Any = None,
    warehouse: Warehouse | None = None,
    triggered_by: str = "cli",
) -> EtlRun:
    """Convenience entrypoint used by the Databricks job and the CLI."""
    config = PipelineConfig.resolve(
        environment=Environment(environment),
        fred_api_key=fred_api_key,
        dbutils=dbutils,
    )
    if warehouse is None and spark is None:
        from fred_pipeline.spark_io import get_spark

        try:
            spark = get_spark()
        except Exception:  # noqa: BLE001  # pragma: no cover - allow no-Spark dry runs
            spark = None
    pipeline = FredPipeline(config, spark=spark, warehouse=warehouse)
    return pipeline.run_from_manifest(manifest_path, triggered_by=triggered_by)
