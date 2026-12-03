from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd


KPI_COLUMNS = [
    "route_id",
    "direction_id",
    "scheduled_visits",
    "on_time_visits",
    "late_visits",
    "missed_visits",
    "on_time_rate",
    "average_delay_seconds",
    "best_rank",
    "worst_rank",
]
REQUIRED_VISIT_COLUMNS = {
    "route_id",
    "direction_id",
    "scheduled_arrival_at",
    "arrival_at",
    "status",
    "lateness_seconds",
}


def calculate_route_kpis(
    stop_visits: pd.DataFrame,
    *,
    as_of: datetime,
    direction_id: str | None = None,
    grace_period: timedelta = timedelta(minutes=5),
) -> pd.DataFrame:
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("as_of must include a timezone")
    if grace_period < timedelta(0):
        raise ValueError("grace_period cannot be negative")
    missing_columns = REQUIRED_VISIT_COLUMNS - set(stop_visits.columns)
    if missing_columns:
        raise ValueError(
            f"stop_visits is missing required columns: {', '.join(sorted(missing_columns))}"
        )

    visits = stop_visits.copy()
    visits["scheduled_arrival_at"] = pd.to_datetime(
        visits["scheduled_arrival_at"], utc=True, errors="raise"
    )
    visits["arrival_at"] = pd.to_datetime(
        visits["arrival_at"], utc=True, errors="raise"
    )
    visits["lateness_seconds"] = pd.to_numeric(
        visits["lateness_seconds"], errors="raise"
    )

    as_of_utc = pd.Timestamp(as_of.astimezone(timezone.utc))
    start_at = as_of_utc - pd.Timedelta(days=7)
    end_at = as_of_utc - pd.Timedelta(grace_period)
    in_window = visits["scheduled_arrival_at"].between(
        start_at,
        end_at,
        inclusive="both",
    )
    visits = visits.loc[in_window]
    if direction_id is not None:
        visits = visits.loc[visits["direction_id"] == direction_id]
    if visits.empty:
        return pd.DataFrame(columns=KPI_COLUMNS)
    if visits[["route_id", "direction_id"]].isna().any().any():
        raise ValueError("stop visits must have route_id and direction_id")

    kpis: list[dict[str, Any]] = []
    for (route_id, current_direction), group in visits.groupby(
        ["route_id", "direction_id"],
        sort=True,
    ):
        on_time_visits = int(group["status"].eq("on_time").sum())
        late_visits = int(group["status"].eq("late").sum())
        missed_visits = int(group["status"].eq("missed").sum())
        arrived = group.loc[group["arrival_at"].notna(), "lateness_seconds"]
        nonnegative_delays = arrived.fillna(0).clip(lower=0)
        average_delay = (
            round(float(nonnegative_delays.mean()), 2)
            if not nonnegative_delays.empty
            else 0.0
        )
        scheduled_visits = len(group)
        kpis.append(
            {
                "route_id": route_id,
                "direction_id": current_direction,
                "scheduled_visits": scheduled_visits,
                "on_time_visits": on_time_visits,
                "late_visits": late_visits,
                "missed_visits": missed_visits,
                "on_time_rate": on_time_visits / scheduled_visits,
                "average_delay_seconds": average_delay,
            }
        )

    result = pd.DataFrame(kpis)
    best_order = result.sort_values(
        [
            "on_time_rate",
            "average_delay_seconds",
            "missed_visits",
            "route_id",
            "direction_id",
        ],
        ascending=[False, True, True, True, True],
        kind="mergesort",
    )
    worst_order = result.sort_values(
        [
            "on_time_rate",
            "average_delay_seconds",
            "missed_visits",
            "route_id",
            "direction_id",
        ],
        ascending=[True, False, False, True, True],
        kind="mergesort",
    )
    result["best_rank"] = pd.Series(
        range(1, len(best_order) + 1),
        index=best_order.index,
        dtype="int64",
    )
    result["worst_rank"] = pd.Series(
        range(1, len(worst_order) + 1),
        index=worst_order.index,
        dtype="int64",
    )
    return result[KPI_COLUMNS]
