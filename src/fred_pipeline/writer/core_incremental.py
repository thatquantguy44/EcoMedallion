"""Bounded append state with the same arithmetic as each full Gold builder."""

from bisect import bisect_left
from collections import deque
from copy import deepcopy
from datetime import date, timedelta
import math

from fred_pipeline.writer.features import (
    YOY_TOLERANCE_DAYS,
    _pct_change,
    _year_ago_value,
    init_expanding_mean_std_state,
    resume_expanding_mean_std,
)
from fred_pipeline.writer.zscore_views import ZSCORE_WINDOWS

WINDOW = max(ZSCORE_WINDOWS)


class CannotResume(ValueError):
    """Use the full reference path for this series instead."""


def valid_pairs(raw):
    return sorted(
        (str(r["observation_date"])[:10], float(r["value"]))
        for r in raw
        if not r.get("is_missing") and r.get("value") is not None
    )


def tail(pairs):
    if not pairs:
        return []
    cutoff = (
        date.fromisoformat(pairs[-1][0]) - timedelta(days=365 + YOY_TOLERANCE_DAYS)
    ).isoformat()
    first = min(
        max(0, len(pairs) - WINDOW), bisect_left(pairs, cutoff, key=lambda p: p[0])
    )
    return [list(p) for p in pairs[first:]]


def daily_suffix(raw, sid, start_date, max_date, mode):
    """Materialize only the affected calendar suffix, retaining carried value."""
    native = {
        str(r["observation_date"])[:10]: r.get("value")
        for r in raw
        if not r.get("is_missing")
    }
    if not native or not max_date:
        return []
    first = max(min(native), start_date) if start_date else min(native)
    before = [d for d in sorted(native) if d < first]
    carry = None
    for day in before:
        if native[day] is not None or mode == "python":
            carry = native[day]
    day = date.fromisoformat(first)
    out = []
    while day.isoformat() <= max_date:
        stamp = day.isoformat()
        value = native.get(stamp)
        if stamp in native and (value is not None or mode == "python"):
            carry = value
        out.append(
            {"series_id": sid, "as_of_date": stamp, "raw_value": value, "value": carry}
        )
        day += timedelta(days=1)
    return out


def seed_state(raw, mode):
    pairs = valid_pairs(raw)
    values = [v for _, v in pairs]
    state = {
        "mode": mode,
        "n": len(values),
        "frontier": max((str(r["observation_date"]) for r in raw), default=None),
        "lookback": tail(pairs),
        "values": values[-WINDOW:],
    }
    prefixes = deque([0.0], maxlen=WINDOW)
    squares = deque([0.0], maxlen=WINDOW)
    total = total_sq = 0.0
    resumable = True
    for v in values:
        total += v
        total_sq += v * v
        prefixes.append(total)
        squares.append(total_sq)
        resumable = (
            resumable
            and math.isfinite(v)
            and math.isfinite(total)
            and math.isfinite(total_sq)
        )
    state.update(
        prefix=list(prefixes),
        prefix_sq=list(squares),
        total=total,
        total_sq=total_sq,
    )
    state["resumable"] = resumable
    if mode == "polars" and values:
        import polars as pl

        series = pl.Series(values, dtype=pl.Float64)
        state["feature_total"] = series.cum_sum()[-1]
        state["feature_sq"] = (series**2).cum_sum()[-1]
    else:
        state["feature_total"] = prefixes[-1]
        state["feature_sq"] = squares[-1]
    if mode == "python":
        moment = init_expanding_mean_std_state()
        # Keep the reference arithmetic while discarding bounded output chunks;
        # checkpoint construction only needs the final accumulator, not every
        # historical mean and standard deviation.
        for start in range(0, len(values), 256):
            moment = resume_expanding_mean_std(moment, values[start : start + 256])[0]
        state["moment"] = moment
    return state


def resume_series(raw, previous, mode, old_rank):
    """Return only new transforms/scores and JSON-serializable updated state.

    old_rank(v) counts persisted prefix values <= v. The terminal-view resumable
    percentile uses different strict-rank semantics and must not be used here.
    """
    if previous.get("mode") != mode or not previous.get("resumable"):
        raise CannotResume("Incompatible or non-finite append state")
    raw = sorted(raw, key=lambda r: str(r["observation_date"]))
    if (
        raw
        and previous["frontier"]
        and str(raw[0]["observation_date"]) <= previous["frontier"]
    ):
        raise CannotResume("A revision needs the full reference history")
    pairs = valid_pairs(raw)
    if len(pairs) > 256 or not all(
        math.isfinite(v) and math.isfinite(v * v) for _, v in pairs
    ):
        raise CannotResume("Bulk/non-finite append uses the reference path")
    state = deepcopy(previous)
    if raw:
        state["frontier"] = str(raw[-1]["observation_date"])
    history = [tuple(p) for p in state["lookback"]]
    dates = [date.fromisoformat(d) for d, _ in history]
    history_values = [v for _, v in history]
    seen = []
    transforms = []
    rolling = []
    heatmap = []
    expressions = []
    for day, v in pairs:
        sid = raw[0]["series_id"]
        i = state["n"]
        prev = history_values[-1] if history_values else None
        dates.append(date.fromisoformat(day))
        history_values.append(v)
        history.append((day, v))
        year_ago = _year_ago_value(dates, history_values, len(dates) - 1)
        state["n"] += 1
        state["total"] += v
        state["total_sq"] += v * v
        state["feature_total"] += v
        state["feature_sq"] += v * v
        if not all(
            math.isfinite(state[k])
            for k in ("total", "total_sq", "feature_total", "feature_sq")
        ):
            raise CannotResume("Overflow requires reference computation")
        state["prefix"].append(state["total"])
        state["prefix_sq"].append(state["total_sq"])
        state["values"].append(v)
        if mode == "python":
            moment, means, stds = resume_expanding_mean_std(state["moment"], [v])
            state["moment"] = moment
            z = (v - means[0]) / stds[0] if stds[0] else None
            transforms.append(
                {
                    "series_id": sid,
                    "observation_date": day,
                    "value": v,
                    "mom": _pct_change(v, prev),
                    "diff": v - prev if prev is not None else None,
                    "yoy": _pct_change(v, year_ago),
                    "zscore": z,
                }
            )
        else:
            expressions.append(
                {
                    "series_id": sid,
                    "observation_date": day,
                    "value": v,
                    "prev": prev,
                    "year_ago": year_ago,
                    "n": state["n"],
                    "total": state["feature_total"],
                    "sq": state["feature_sq"],
                }
            )
        seen.append(v)
        heat = {
            "series_id": sid,
            "observation_date": day,
            "value": v,
            "zscore_expanding": None,
            "percentile_expanding": (old_rank(v) + sum(x <= v for x in seen))
            / state["n"]
            * 100.0,
        }
        for w in ZSCORE_WINDOWS:
            z = pct = None
            if i >= w:
                base = state["values"][-w - 1]
                mean = (state["total"] - state["prefix"][-w - 1]) / w
                var = max(
                    (state["total_sq"] - state["prefix_sq"][-w - 1]) / w - mean * mean,
                    0.0,
                )
                std = var**0.5
                z = (v - mean) / std if std > 1e-12 else None
                pct = sum(x <= v for x in state["values"][-w:]) / w * 100.0
                rolling.append(
                    {
                        "series_id": sid,
                        "observation_date": day,
                        "window": w,
                        "value": v,
                        "change": v - base,
                        "pct_change": (v - base) / base if base else None,
                        "zscore": z,
                        "percentile": pct,
                    }
                )
            heat[f"zscore_{w}"] = z
            heat[f"percentile_{w}"] = pct
        heatmap.append(heat)
        state["prefix"] = state["prefix"][-WINDOW:]
        state["prefix_sq"] = state["prefix_sq"][-WINDOW:]
        state["values"] = state["values"][-WINDOW:]
    if mode == "polars" and expressions:
        import polars as pl

        frame = pl.DataFrame(
            expressions, schema_overrides={"prev": pl.Float64, "year_ago": pl.Float64}
        ).with_columns((pl.col("total") / pl.col("n")).alias("mean"))
        frame = frame.with_columns(
            (pl.col("sq") / pl.col("n") - pl.col("mean") ** 2)
            .clip(lower_bound=0)
            .sqrt()
            .alias("std")
        )
        frame = frame.with_columns(
            pl.when(pl.col("prev").is_not_null())
            .then((pl.col("value") - pl.col("prev")) / pl.col("prev"))
            .otherwise(None)
            .alias("mom"),
            pl.when(pl.col("prev").is_not_null())
            .then(pl.col("value") - pl.col("prev"))
            .otherwise(None)
            .alias("diff"),
            pl.when(pl.col("year_ago").is_not_null() & (pl.col("year_ago") != 0))
            .then((pl.col("value") - pl.col("year_ago")) / pl.col("year_ago"))
            .otherwise(None)
            .alias("yoy"),
            pl.when(pl.col("std") > 0)
            .then((pl.col("value") - pl.col("mean")) / pl.col("std"))
            .otherwise(None)
            .alias("zscore"),
        )
        transforms = frame.select(
            "series_id", "observation_date", "value", "mom", "diff", "yoy", "zscore"
        ).to_dicts()
    for heat, transform in zip(heatmap, transforms):
        heat["zscore_expanding"] = transform["zscore"]
    state["lookback"] = tail(history)
    return transforms, rolling, heatmap, state
