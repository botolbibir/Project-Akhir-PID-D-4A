import unittest
from datetime import datetime, timezone

from app.telemetry import aggregate_vehicle_window, create_sample_message


class SampleMessageTests(unittest.TestCase):
    def test_creates_the_required_telemetry_envelope(self):
        sampled_at = datetime(2026, 11, 20, 2, 15, 2, tzinfo=timezone.utc)

        message = create_sample_message(
            vehicle_id="BUS-001",
            route_id="R01",
            sampled_at=sampled_at,
            speed_kmh=20.4,
        )

        self.assertEqual(
            set(message),
            {
                "message_id",
                "device_id",
                "device_type",
                "vehicle_id",
                "route_id",
                "direction_id",
                "trip_id",
                "timestamp",
                "data",
            },
        )
        self.assertEqual(message["device_id"], "TEL-001")
        self.assertEqual(message["timestamp"], "2026-11-20T02:15:02Z")
        self.assertEqual(message["trip_id"], "R01-OUT-BUS-001-SAMPLE")
        self.assertEqual(message["data"]["speed_kmh"], 20.4)
        self.assertEqual(message["data"]["heading"], 0.0)
        self.assertEqual(message["data"]["occupancy"], 18)


class WindowAggregateTests(unittest.TestCase):
    def test_aggregates_speed_and_unique_bus_statuses(self):
        aggregate = aggregate_vehicle_window(
            [
                {
                    "average_speed_kmh": 10.0,
                    "sample_count": 2,
                    "latest_speed_kmh": 0.0,
                },
                {
                    "average_speed_kmh": 20.0,
                    "sample_count": 1,
                    "latest_speed_kmh": 20.0,
                },
            ]
        )

        self.assertEqual(aggregate["average_speed_kmh"], 13.333333)
        self.assertEqual(aggregate["sample_count"], 3)
        self.assertEqual(aggregate["moving_bus_count"], 1)
        self.assertEqual(aggregate["stopped_bus_count"], 1)

    def test_empty_window_has_zero_counts_and_no_average(self):
        aggregate = aggregate_vehicle_window([])

        self.assertIsNone(aggregate["average_speed_kmh"])
        self.assertEqual(aggregate["sample_count"], 0)
        self.assertEqual(aggregate["moving_bus_count"], 0)
        self.assertEqual(aggregate["stopped_bus_count"], 0)


if __name__ == "__main__":
    unittest.main()
