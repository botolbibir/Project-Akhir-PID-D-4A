import unittest
from datetime import datetime, timedelta, timezone

import pandas as pd

from app.route_analytics import calculate_route_kpis


class RouteAnalyticsTests(unittest.TestCase):
    def test_seven_day_kpis_filter_directions_and_rank_with_documented_tie_breaks(self):
        as_of = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)
        window_start = as_of - timedelta(days=7)
        grace_cutoff = as_of - timedelta(minutes=5)

        def visit(route_id, scheduled_at, status, lateness_seconds=None, direction="OUT"):
            arrival_at = (
                None
                if status == "missed"
                else scheduled_at + timedelta(seconds=lateness_seconds or 0)
            )
            return {
                "route_id": route_id,
                "direction_id": direction,
                "scheduled_arrival_at": scheduled_at,
                "arrival_at": arrival_at,
                "status": status,
                "lateness_seconds": lateness_seconds,
            }

        visits = [
            visit("R01", window_start, "on_time", 0),
            visit("R01", window_start + timedelta(hours=1), "late", 80),
            visit("R01", window_start + timedelta(hours=2), "missed"),
            visit("R01", grace_cutoff + timedelta(seconds=1), "on_time", 0),
            visit("R01", window_start - timedelta(seconds=1), "on_time", 0),
            visit("R02", window_start + timedelta(hours=3), "on_time", 0),
            visit("R02", window_start + timedelta(hours=4), "on_time", 0),
            visit("R02", window_start + timedelta(hours=5), "late", 80),
            visit("R04", window_start + timedelta(hours=6), "on_time", 0),
            visit("R04", window_start + timedelta(hours=7), "late", 120),
            visit("R06", window_start + timedelta(hours=8), "on_time", 0),
            visit("R06", window_start + timedelta(hours=9), "on_time", 0),
            visit("R06", window_start + timedelta(hours=10), "on_time", 0),
            visit("R06", window_start + timedelta(hours=11), "late", 100),
            visit("R06", window_start + timedelta(hours=12), "late", 100),
            visit("R06", window_start + timedelta(hours=13), "missed"),
            visit("R07", window_start + timedelta(hours=14), "on_time", 0),
            visit("R07", window_start + timedelta(hours=15), "on_time", 0),
            visit("R07", window_start + timedelta(hours=16), "late", 80),
            visit("R07", window_start + timedelta(hours=17), "late", 80),
            visit("R99", window_start + timedelta(hours=15), "on_time", 0, "IN"),
        ]

        result = calculate_route_kpis(
            pd.DataFrame(visits),
            as_of=as_of,
            direction_id="OUT",
        )
        by_route = result.set_index("route_id")

        self.assertEqual(by_route.loc["R01", "scheduled_visits"], 3)
        self.assertEqual(by_route.loc["R01", "on_time_visits"], 1)
        self.assertEqual(by_route.loc["R01", "missed_visits"], 1)
        self.assertAlmostEqual(by_route.loc["R01", "on_time_rate"], 1 / 3)
        self.assertEqual(by_route.loc["R01", "average_delay_seconds"], 40)
        self.assertNotIn("R99", by_route.index)
        self.assertEqual(
            result.sort_values("best_rank")["route_id"].tolist(),
            ["R02", "R07", "R06", "R04", "R01"],
            result[
                ["route_id", "average_delay_seconds", "best_rank", "worst_rank"]
            ].to_string(index=False),
        )
        self.assertEqual(
            result.sort_values("worst_rank")["route_id"].tolist(),
            ["R01", "R04", "R06", "R07", "R02"],
        )


if __name__ == "__main__":
    unittest.main()
