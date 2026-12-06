"""Spec023: bounded immutable economic history captures; separate from the v1 feed."""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Any

from fred_pipeline.economic_feed import EconomicFeedError, _aware, load_catalog

HISTORY_SERIES = (
    "SOFR",
    "OBFR",
    "SOFR30DAYAVG",
    "SOFR90DAYAVG",
    "SOFR180DAYAVG",
    "BAMLC0A0CM",
    "BAMLC0A3CA",
    "BAMLC0A4CBBB",
    "BAMLH0A0HYM2",
    "T10Y2Y",
    "T10Y3M",
    "DCPF3M",
    "DTB3",
)
# This literal predicate matches spec023/history_index.sql even for generic
# prepared query plans. The required subset remains separately parameterized.
HISTORY_PREDICATE = (
    "source = 'fred' AND series_id IN ("
    + ",".join("'" + series + "'" for series in HISTORY_SERIES)
    + ")"
)


def _token(value: Any) -> str:
    if not isinstance(value, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", value
    ):
        raise EconomicFeedError("invalid history identity")
    return value


def _stamp(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def build_history_capture(
    source_rows, *, selection_at, required_series, audit_run_id, capture_only_series=()
):
    """Export every scoped known event, including missing/deleted winning states."""
    selection = _aware(selection_at)
    catalog = load_catalog()
    wanted = tuple(sorted(required_series))
    if not wanted or len(set(wanted)) != len(wanted) or not set(wanted) <= set(catalog):
        raise EconomicFeedError("invalid required history series")
    if not set(capture_only_series) <= set(wanted):
        raise EconomicFeedError("capture-only history scope is invalid")
    if len(source_rows) > 4096:
        raise EconomicFeedError("economic history exceeds the bounded event limit")
    start, end = selection.date() - timedelta(days=7), selection.date()
    groups = defaultdict(list)
    identities = set()
    revision_bases = {}
    for source in source_rows:
        sid = source.get("series_id")
        if source.get("source") != "fred" or sid not in wanted:
            raise EconomicFeedError("history event outside reviewed source scope")
        try:
            observed = date.fromisoformat(str(source["observation_date"]))
            provider = (
                None
                if sid in capture_only_series and not source.get("realtime_start")
                else date.fromisoformat(str(source["realtime_start"]))
            )
        except (KeyError, ValueError):
            raise EconomicFeedError(
                "history observation or provider revision date is unknown"
            ) from None
        available = _aware(source.get("ingested_at"))
        if (
            not start <= observed <= end
            or not (
                datetime.combine(observed, datetime.min.time(), timezone.utc)
                <= available
                <= selection
            )
            or (provider is not None and provider > available.date())
        ):
            raise EconomicFeedError("history event outside actual capture boundary")
        identity = _token(source.get("observation_event_id"))
        digest = source.get("row_hash")
        if (
            identity in identities
            or not isinstance(digest, str)
            or not re.fullmatch("[a-f0-9]{64}", digest)
        ):
            raise EconomicFeedError("invalid or duplicate history event identity")
        identities.add(identity)
        if any(
            source.get(flag) not in (None, False, True, 0, 1)
            for flag in ("is_deleted", "is_missing")
        ):
            raise EconomicFeedError("history has invalid missing/deletion metadata")
        deleted = source.get("is_deleted") in (True, 1) or source.get(
            "observation_action"
        ) in (
            "delete",
            "deleted",
            "withdraw",
            "withdrawn",
        )
        missing = source.get("is_missing") in (True, 1)
        value = source.get("value")
        if (
            not deleted
            and not missing
            and (type(value) not in (int, float) or not math.isfinite(value))
        ):
            raise EconomicFeedError("history contains an invalid numeric observation")
        row = {
            "series_id": sid,
            "observation_date": observed.isoformat(),
            "available_at": _stamp(available),
            "captured_at": _stamp(selection),
            "revision_id": identity,
            "source_snapshot_hash": digest,
            "status": "withdrawn" if deleted else ("unavailable" if missing else "ok"),
            "rate_pct": None if deleted or missing else float(value),
            "rate_basis": catalog[sid],
        }
        if provider is None:
            row["revision_basis"] = "capture"
        else:
            row["provider_revision_date"] = provider.isoformat()
        key = (sid, observed)
        basis = "capture" if provider is None else "provider"
        if revision_bases.setdefault(key, basis) != basis:
            raise EconomicFeedError("history observation has mixed revision bases")
        groups[(sid, observed, provider or date.min)].append(row)
    rows = []
    for key in sorted(groups):
        ordered = sorted(groups[key], key=lambda row: _aware(row["available_at"]))
        if len({row["available_at"] for row in ordered}) != len(ordered):
            raise EconomicFeedError("history has ambiguous capture ordering")
        rows.extend(
            {**row, "revision_sequence": index} for index, row in enumerate(ordered)
        )
    capture = {
        "schema_version": "economic-history-v1",
        "selection_at": _stamp(selection),
        "window_start": start.isoformat(),
        "window_end": end.isoformat(),
        "requested_series": wanted,
        "audit_run_id": _token(audit_run_id),
        "rows": rows,
    }
    digest = hashlib.sha256(
        json.dumps(
            capture,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode()
    ).hexdigest()
    return {**capture, "capture_hash": digest}


def _capture_and_publish(
    connection, *, required_series, audit_run_id, capture_only_series=()
):
    """Hold the retained-event fence through capture and atomic publication."""
    from psycopg.pq import TransactionStatus

    if connection.info.transaction_status != TransactionStatus.IDLE:
        raise EconomicFeedError("history capture requires an idle connection")
    wanted = tuple(sorted(required_series))
    if (
        not wanted
        or len(set(wanted)) != len(wanted)
        or not set(wanted) <= set(HISTORY_SERIES)
    ):
        raise EconomicFeedError("invalid required history series")
    with connection.transaction():
        connection.execute("SET LOCAL lock_timeout = '5s'")
        connection.execute("SET LOCAL statement_timeout = '10s'")
        connection.execute(
            "SELECT pg_advisory_xact_lock(hashtext('economic_rate_history_capture'))"
        )
        connection.execute("LOCK TABLE silver.fred_observation_history IN SHARE MODE")
        end = datetime.now(timezone.utc).date()
        start = end - timedelta(days=7)
        columns = (
            "source, series_id, observation_date, value, is_missing, realtime_start, "
            "ingested_at, observation_event_id, row_hash, is_deleted, observation_action"
        )
        rows = connection.execute(
            "SELECT " + columns + " FROM silver.fred_observation_history "
            "WHERE " + HISTORY_PREDICATE + " AND series_id = ANY(%s) "
            "AND observation_date >= %s AND observation_date <= %s LIMIT 4097",
            (list(wanted), start.isoformat(), end.isoformat()),
        ).fetchall()
        captured = datetime.now(timezone.utc)
        if captured.date() != end:
            raise EconomicFeedError("history capture crossed UTC midnight; retry")
        capture = build_history_capture(
            rows,
            selection_at=captured,
            required_series=wanted,
            audit_run_id=audit_run_id,
            capture_only_series=capture_only_series,
        )
        connection.execute("""CREATE TABLE IF NOT EXISTS gold.economic_rate_history_capture (
            slot INTEGER PRIMARY KEY CHECK (slot = 1), selection_at TIMESTAMPTZ NOT NULL,
            capture_hash TEXT NOT NULL, payload TEXT NOT NULL)""")
        prior = connection.execute(
            "SELECT selection_at, capture_hash FROM gold.economic_rate_history_capture WHERE slot = 1"
        ).fetchone()
        if prior and (
            _aware(prior["selection_at"]) > captured
            or (
                _aware(prior["selection_at"]) == captured
                and prior["capture_hash"] != capture["capture_hash"]
            )
        ):
            raise EconomicFeedError(
                "history capture is older than the accepted generation"
            )
        connection.execute(
            "DELETE FROM gold.economic_rate_history_capture WHERE slot = 1"
        )
        connection.execute(
            "INSERT INTO gold.economic_rate_history_capture VALUES (1, %s, %s, %s)",
            (
                captured,
                capture["capture_hash"],
                json.dumps(capture, sort_keys=True, allow_nan=False),
            ),
        )
    return capture


def refresh_history(config, warehouse, *, required_series, manifest_path="manifests"):
    from fred_pipeline.manifest import all_series, load_manifests
    from fred_pipeline.pipeline import FredPipeline

    wanted = tuple(sorted(required_series))
    if (
        not wanted
        or len(set(wanted)) != len(wanted)
        or not set(wanted) <= set(load_catalog())
    ):
        raise EconomicFeedError("invalid required history series")
    manifests = load_manifests(manifest_path)
    specs = [
        spec
        for spec in all_series(manifests, active_only=True)
        if spec.series_id in wanted
    ]
    if (
        len(specs) != len(wanted)
        or {s.series_id for s in specs} != set(wanted)
        or any(s.source != "fred" for s in specs)
    ):
        raise EconomicFeedError("required history manifests are missing or ambiguous")
    warehouse.sync_meta(manifests)
    pipeline = FredPipeline(
        config, warehouse=warehouse, safe_errors=True, plan_notifications=False
    )
    pipeline._defer_run_alerts = True
    run = pipeline.run(
        specs,
        triggered_by="economic-history-refresh",
        build_gold_layer=False,
        skip_not_due=False,
    )
    if (
        run.series_failed
        or run.series_succeeded != len(wanted)
        or not pipeline._audit_persisted
    ):
        raise EconomicFeedError("complete audited history refresh is required")
    return _capture_and_publish(
        warehouse._pg_conn,
        required_series=wanted,
        audit_run_id=run.run_id,
        capture_only_series=tuple(
            spec.series_id for spec in specs if not spec.vintage_enabled
        ),
    )


def main():
    import argparse
    import logging
    import os

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default=None)
    parser.add_argument("--series", nargs="+", required=True)
    parser.add_argument("--dsn-env", default="FRED_POSTGRES_LOCAL_DSN")
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    warehouse = None
    try:
        from fred_pipeline.config import PipelineConfig
        from fred_pipeline.io.postgres_store import PostgresWarehouse

        if not os.environ.get(args.dsn_env):
            raise EconomicFeedError(
                "explicit warehouse DSN environment input is required"
            )
        config = PipelineConfig.resolve(
            config_file=args.config, notify_on="never", alert_webhook_url=""
        )
        warehouse = PostgresWarehouse(
            config, initialize=False, dsn=os.environ[args.dsn_env]
        )
        capture = refresh_history(config, warehouse, required_series=args.series)
        print(
            json.dumps(
                {
                    "status": "published",
                    "selection_at": capture["selection_at"],
                    "capture_hash": capture["capture_hash"],
                    "series": capture["requested_series"],
                    "events": len(capture["rows"]),
                }
            )
        )
        return 0
    except Exception as error:
        print(
            json.dumps(
                {
                    "status": "failed",
                    "reason": str(error)
                    if isinstance(error, EconomicFeedError)
                    else "economic history refresh failed; inspect source health",
                }
            )
        )
        return 1
    finally:
        if warehouse is not None:
            warehouse.close()


if __name__ == "__main__":
    raise SystemExit(main())
