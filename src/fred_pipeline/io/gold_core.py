"""Change-aware core Gold refresh, shared by SQLite and PostgreSQL.

Recompute complete affected series: old revisions and expanding statistics need
their original history. Keep only a per-series daily tail in the checkpoint so
calendar extension does not reread a dense multi-million-row daily panel.
"""

from dataclasses import dataclass, field
from datetime import date, timedelta
import hashlib
import json
import os

from fred_pipeline.performance import span
from fred_pipeline.writer.zscore_views import ZSCORE_WINDOWS, compute_zscore_tables

CHECKPOINT = "gold_core_features"
FEATURE_TABLES = (
    "gold_fred_macro_feature_daily",
    "gold_fred_feature_transforms",
    "gold_fred_series_zscore_rolling",
    "gold_zscore_heatmap",
)


def batches(values, size=400):
    """Yield bounded stable slices, shared by computation and SQL replacement."""
    if size < 1:
        raise ValueError("batch size must be positive")
    for start in range(0, len(values), size):
        yield values[start : start + size]


def series_predicate(series_ids):
    """Bound SQL values; an explicit empty selection never means all series."""
    if series_ids is None:
        return "", ()
    if not series_ids:
        return " WHERE 1 = 0", ()
    return " WHERE series_id IN (" + ",".join("?" for _ in series_ids) + ")", tuple(
        series_ids
    )


def delete_series(warehouse, table, series_ids):
    # Table identifiers are internal constants, never launch configuration.
    if series_ids is None:
        warehouse.conn.execute(f"DELETE FROM {table}")
    else:
        for batch in batches(series_ids):
            clause, params = series_predicate(batch)
            warehouse.conn.execute(f"DELETE FROM {table}{clause}", params)


@dataclass
class CoreRefresh:
    full: bool
    touched: dict
    watermark: str
    config_hash: str
    previous: dict
    state: dict = field(default_factory=dict)

    @property
    def series_ids(self):
        return None if self.full else sorted(self.touched)


def plan_refresh(warehouse, *, full, mode):
    with span("gold.core_change_detection") as measurement:
        watermark = warehouse._get_build_watermark()
        touched, new_watermark = warehouse._touched_series_since_watermark(watermark)
        checkpoint = (
            {} if full else warehouse._load_checkpoints(CHECKPOINT).get("core", {})
        )
        config_hash = hashlib.sha256(
            json.dumps(
                {"version": 1, "mode": mode, "windows": ZSCORE_WINDOWS},
                sort_keys=True,
            ).encode()
        ).hexdigest()
        previous = checkpoint.get("state", {})
        if not isinstance(previous, dict):
            previous = {}
        rebuild = (
            full
            or checkpoint.get("config_hash") != config_hash
            or not isinstance(previous.get("daily_tail"), dict)
        )
        measurement.count("series_count", len(touched))
    return CoreRefresh(rebuild, touched, new_watermark, config_hash, previous)


def refresh_features(warehouse, plan, *, mode, builders, series_ids, max_date):
    build_daily, build_transforms = builders
    insert = warehouse._insert_frame if mode == "polars" else warehouse._insert
    changed = series_ids if plan.full else sorted(plan.touched)
    previous_date = plan.previous.get("max_date")
    daily_tail = {} if plan.full else dict(plan.previous["daily_tail"])
    retreat = bool(previous_date and (not max_date or max_date < previous_date))
    batch_size = max(1, int(os.environ.get("FRED_GOLD_SERIES_BATCH_SIZE", "32")))

    with span("gold.core_features") as measurement:
        measurement.count("series_count", len(changed))
        if not changed and not plan.full:
            measurement.outcome("unchanged")
        with span("gold.core_replace"):
            for table in FEATURE_TABLES:
                delete_series(warehouse, table, None if plan.full else changed)
            if retreat and not plan.full:
                delete_series(warehouse, FEATURE_TABLES[0], None)

        # A daily frontier is driven by input dates, not today's wall clock.
        if (
            not plan.full
            and not retreat
            and previous_date
            and max_date
            and max_date > previous_date
        ):
            with span("gold.daily_extension") as extension:
                # Changed series are rebuilt below; don't append their old tails.
                tails = {
                    sid: value
                    for sid, value in daily_tail.items()
                    if sid not in plan.touched
                }
                day = date.fromisoformat(previous_date) + timedelta(days=1)
                count = 0
                while day.isoformat() <= max_date:
                    count += warehouse._insert(
                        FEATURE_TABLES[0],
                        [
                            {
                                "series_id": sid,
                                "as_of_date": day.isoformat(),
                                "raw_value": None,
                                "value": value,
                            }
                            for sid, value in tails.items()
                        ],
                    )
                    day += timedelta(days=1)
                extension.count("rows_written", count)

        for batch in batches(changed, batch_size):
            rows = warehouse._read_gold_latest_subset(series_ids=batch)
            if not retreat or plan.full:
                with span("gold.daily_feature_matrix"):
                    insert(FEATURE_TABLES[0], build_daily(rows, max_date=max_date))
            for sid in batch:
                daily_tail.pop(sid, None)
            for row in rows:
                if not row.get("is_missing"):
                    daily_tail[row["series_id"]] = row.get("value")
            with span("gold.feature_transforms"):
                transforms = build_transforms(rows)
                insert(FEATURE_TABLES[1], transforms)
            groups = (
                (
                    frame.to_dicts()
                    for _, frame in transforms.group_by(
                        "series_id", maintain_order=True
                    )
                )
                if mode == "polars"
                else (transforms,)
            )
            # Only one series/batch of Python output is retained at a time.
            for group in groups:
                with span("gold.zscore_tables"):
                    rolling, heatmap = compute_zscore_tables(group)
                warehouse._insert(FEATURE_TABLES[2], rolling)
                warehouse._insert(FEATURE_TABLES[3], heatmap)

        if retreat and not plan.full:
            with span("gold.daily_frontier_rebuild"):
                for batch in batches(series_ids, batch_size):
                    rows = warehouse._read_gold_latest_subset(series_ids=batch)
                    insert(FEATURE_TABLES[0], build_daily(rows, max_date=max_date))
        plan.state = {"max_date": max_date, "daily_tail": daily_tail}


def finish_refresh(warehouse, plan):
    if plan.full or plan.touched or plan.state != plan.previous:
        warehouse._write_checkpoints_batch(
            CHECKPOINT,
            [
                (
                    "core",
                    plan.state.get("max_date") or "",
                    plan.state,
                    plan.config_hash,
                ),
            ],
        )
