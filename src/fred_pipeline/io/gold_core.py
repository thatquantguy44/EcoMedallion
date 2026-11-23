"""Change-aware core Gold refresh, shared by SQLite and PostgreSQL.

Resume strict appends and replace only changed suffixes. Old revisions may
recompute their original history. State and output batches stay bounded; the
daily tail extends the panel without rereading dense calendar history.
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


def series_predicate(series_ids, start_dates=None, date_column="observation_date"):
    """Bound SQL values; an explicit empty selection never means all series."""
    if series_ids is None:
        return "", ()
    if not series_ids:
        return " WHERE 1 = 0", ()
    if start_dates:
        clauses = []
        params = []
        for sid in series_ids:
            clause = "series_id = ?"
            params.append(sid)
            if sid in start_dates:
                clause += f" AND {date_column} >= ?"
                params.append(start_dates[sid])
            clauses.append(f"({clause})")
        return " WHERE (" + " OR ".join(clauses) + ")", tuple(params)
    return " WHERE series_id IN (" + ",".join("?" for _ in series_ids) + ")", tuple(
        series_ids
    )


def delete_series(
    warehouse, table, series_ids, start_dates=None, date_column="observation_date"
):
    # Table identifiers are internal constants, never launch configuration.
    if series_ids is None:
        warehouse.conn.execute(f"DELETE FROM {table}")
    else:
        for batch in batches(series_ids):
            clause, params = series_predicate(batch, start_dates, date_column)
            warehouse.conn.execute(f"DELETE FROM {table}{clause}", params)


@dataclass
class CoreRefresh:
    full: bool
    touched: dict
    watermark: str
    previous_watermark: str
    config_hash: str
    previous: dict
    state: dict = field(default_factory=dict)
    reason: str = "incremental"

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
                {"version": 2, "mode": mode, "windows": ZSCORE_WINDOWS},
                sort_keys=True,
            ).encode()
        ).hexdigest()
        previous = checkpoint.get("state", {})
        if not isinstance(previous, dict):
            previous = {}
        if full:
            reason = "forced_full"
        elif not checkpoint:
            reason = "missing_checkpoint"
        elif checkpoint.get("config_hash") != config_hash:
            reason = "configuration_changed"
        elif not isinstance(previous.get("daily_tail"), dict):
            reason = "missing_daily_tail"
        else:
            reason = "incremental" if touched else "unchanged"
        rebuild = reason not in {"incremental", "unchanged"}
        measurement.attributes["reason"] = reason
        measurement.count("series_count", len(touched))
    plan = CoreRefresh(
        full=rebuild,
        touched=touched,
        watermark=new_watermark,
        previous_watermark=watermark,
        config_hash=config_hash,
        previous=previous,
        reason=reason,
    )
    return plan


def refresh_features(warehouse, plan, *, mode, builders, series_ids, max_date):
    from collections import Counter, defaultdict
    from fred_pipeline.writer.core_incremental import (
        CannotResume,
        daily_suffix,
        resume_series,
        seed_state,
    )

    build_daily, build_transforms = builders
    insert = warehouse._insert_frame if mode == "polars" else warehouse._insert
    changed = series_ids if plan.full else sorted(plan.touched)
    starts = None if plan.full else plan.touched
    previous_date = plan.previous.get("max_date")
    daily_tail = {} if plan.full else dict(plan.previous["daily_tail"])
    old_tail = dict(daily_tail)
    retreat = bool(previous_date and (not max_date or max_date < previous_date))
    batch_size = max(1, int(os.environ.get("FRED_GOLD_SERIES_BATCH_SIZE", "16")))

    with span("gold.core_features", reason=plan.reason) as measurement:
        measurement.count("series_count", len(changed))
        if not changed and not plan.full:
            measurement.outcome("unchanged")
        if plan.full:
            warehouse._clear_checkpoints("gold_core_series")
        # Extend all old tails first. Changed suffixes are replaced below, so
        # gaps before a later new print retain their correct previous value.
        if (
            not plan.full
            and not retreat
            and previous_date
            and max_date
            and max_date > previous_date
        ):
            with span("gold.daily_extension") as extension:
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
                            for sid, value in daily_tail.items()
                        ],
                    )
                    day += timedelta(days=1)
                extension.count("rows_written", count)
        with span("gold.core_replace"):
            for table in FEATURE_TABLES:
                delete_series(
                    warehouse,
                    table,
                    None if plan.full else changed,
                    starts,
                    "as_of_date" if table == FEATURE_TABLES[0] else "observation_date",
                )
            if retreat and not plan.full:
                delete_series(warehouse, FEATURE_TABLES[0], None)

        for batch in batches(changed, batch_size):
            checkpoints = (
                {}
                if plan.full
                else warehouse._load_checkpoints("gold_core_series", entity_keys=batch)
            )
            updates = []
            append = {}
            reasons = Counter()
            for sid in batch:
                checkpoint = checkpoints.get(sid, {})
                state = checkpoint.get("state", {})
                if plan.full:
                    reason = plan.reason
                elif not checkpoint:
                    reason = "missing_checkpoint"
                elif checkpoint.get("config_hash") != plan.config_hash:
                    reason = "configuration_changed"
                elif not state.get("resumable") or not state.get("frontier"):
                    reason = "not_resumable"
                elif plan.touched[sid] <= state["frontier"]:
                    reason = "historical_revision"
                else:
                    reason = "append"
                    append[sid] = state
                reasons[reason] += 1
            for reason, count in reasons.items():
                with span("gold.core_resume_plan", reason=reason) as selection:
                    selection.count("series_count", count)
            read_starts = {sid: plan.touched[sid] for sid in append}
            rows = warehouse._read_gold_latest_subset(
                series_ids=batch, start_dates=read_starts
            )
            grouped = defaultdict(list)
            for row in rows:
                grouped[row["series_id"]].append(row)
            full_rows = [r for r in rows if r["series_id"] not in append]
            full_transforms = {}
            if full_rows:
                with span("gold.feature_transforms"):
                    transformed = build_transforms(full_rows)
                    if plan.full:
                        insert(FEATURE_TABLES[1], transformed)
                if mode == "polars":
                    for _, frame in transformed.group_by(
                        "series_id", maintain_order=True
                    ):
                        # Keep native frames until their series is processed.
                        # Materializing every dict here overlaps the dense
                        # daily-frame build and needlessly increases peak RSS.
                        full_transforms[frame["series_id"][0]] = frame
                else:
                    for row in transformed:
                        full_transforms.setdefault(row["series_id"], []).append(row)
                # The grouped frames/lists own the remaining inputs; the
                # full transform container is no longer needed.
                transformed = None
            if plan.full:
                with span("gold.daily_feature_matrix"):
                    insert(FEATURE_TABLES[0], build_daily(rows, max_date=max_date))
            for sid in batch:
                raw = grouped[sid]
                state = append.get(sid)
                outputs = None
                start = None if plan.full else plan.touched[sid]
                if state:
                    ranks = {}

                    def old_rank(value):
                        if value not in ranks:
                            result = warehouse.conn.execute(
                                "SELECT COUNT(*) AS n, SUM(CASE WHEN value <= ? THEN 1 ELSE 0 END) AS rank "
                                "FROM gold_fred_feature_transforms WHERE series_id=? AND observation_date<=?",
                                (value, sid, state["frontier"]),
                            ).fetchone()
                            if result["n"] != state["n"]:
                                raise ValueError(
                                    "Core prefix does not match its checkpoint; run gold --full"
                                )
                            ranks[value] = result["rank"] or 0
                        return ranks[value]

                    try:
                        with span("gold.core_append", series_id=sid):
                            outputs = resume_series(raw, state, mode, old_rank)
                    except CannotResume:
                        with span("gold.core_resume_fallback", reason="invalid_append"):
                            raw = warehouse._read_gold_latest_subset(series_ids=[sid])
                    else:
                        # This prefix point is only a carry seed; its date is
                        # before the emitted suffix, so it cannot invent a raw row.
                        daily_raw = (
                            [
                                {
                                    "series_id": sid,
                                    "observation_date": state["frontier"],
                                    "value": old_tail[sid],
                                    "is_missing": False,
                                }
                            ]
                            if sid in old_tail
                            else []
                        ) + raw
                if outputs is None:
                    with span("gold.feature_transforms"):
                        values = full_transforms.pop(sid, None)
                        if values is not None and mode == "polars":
                            values = values.to_dicts()
                        if values is None:
                            transformed = build_transforms(raw)
                            values = (
                                transformed.to_dicts()
                                if mode == "polars"
                                else transformed
                            )
                    with span("gold.zscore_tables"):
                        rolling, heatmap = compute_zscore_tables(
                            values, start_date=start
                        )
                    transforms = [
                        r
                        for r in values
                        if start is None or r["observation_date"] >= start
                    ]
                    outputs = (transforms, rolling, heatmap, seed_state(raw, mode))
                    daily_raw = raw
                transforms, rolling, heatmap, new_state = outputs
                if not plan.full:
                    warehouse._insert(FEATURE_TABLES[1], transforms)
                    if not retreat:
                        with span("gold.daily_feature_matrix"):
                            warehouse._insert(
                                FEATURE_TABLES[0],
                                daily_suffix(daily_raw, sid, start, max_date, mode),
                            )
                warehouse._insert(FEATURE_TABLES[2], rolling)
                warehouse._insert(FEATURE_TABLES[3], heatmap)
                daily_tail.pop(sid, None)
                for row in daily_raw:
                    if not row.get("is_missing"):
                        value = row.get("value")
                        if (
                            value is not None
                            or mode == "python"
                            or sid not in daily_tail
                        ):
                            daily_tail[sid] = value
                updates.append(
                    (sid, new_state["frontier"] or "", new_state, plan.config_hash)
                )
                del outputs, transforms, rolling, heatmap, daily_raw
            # Flush progress inside the existing transaction, not a commit.
            # Retaining every series' state until the end would defeat bounded
            # memory on a full warehouse build.
            warehouse._write_checkpoints_batch("gold_core_series", updates)
            del rows, grouped, full_rows, full_transforms, checkpoints, updates
            transformed = values = frame = new_state = state = None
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
