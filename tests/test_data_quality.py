import unittest
from datetime import datetime, timedelta, timezone

from app.data_quality import (
    ANOMALY_TYPES,
    DEFAULT_ANOMALY_RATE,
    classify_event_order,
    classify_telemetry,
    evaluate_quality,
    implied_speed_kmh,
    inject_anomalies,
)
from app.telemetry import create_sample_message


class DataQualityTests(unittest.TestCase):
    def setUp(self):
        self.sampled_at = datetime(2026, 11, 27, 4, 0, tzinfo=timezone.utc)
        self.message = create_sample_message(
            "BUS-001",
            "R01",
            self.sampled_at,
            latitude=-6.9147,
            longitude=107.6098,
            speed_kmh=20,
        )

    def test_seeded_injections_preserve_the_envelope_and_keep_manifest_separate(self):
        first = inject_anomalies(self.message, seed=37, rate=1.0)
        second = inject_anomalies(self.message, seed=37, rate=1.0)

        self.assertEqual(first, second)
        injected, delay_seconds, anomaly_types, manifest = first
        self.assertEqual(set(anomaly_types), set(ANOMALY_TYPES))
        self.assertEqual(set(injected), set(self.message))
        self.assertGreaterEqual(delay_seconds, 1)
        self.assertLessEqual(delay_seconds, 15)
        self.assertTrue(all(entry["message_id"] == self.message["message_id"] for entry in manifest))
        self.assertTrue(all(entry["anomaly_type"] in ANOMALY_TYPES for entry in manifest))
        self.assertEqual(DEFAULT_ANOMALY_RATE, 0.0002)

    def test_gps_jump_has_an_implausible_speed_without_changing_reported_speed(self):
        injected, _, anomaly_types, _ = inject_anomalies(
            self.message,
            seed=37,
            rate=1.0,
        )

        self.assertIn("gps_jump", anomaly_types)
        self.assertEqual(injected["data"]["speed_kmh"], 20.0)
        previous = dict(self.message)
        previous["timestamp"] = (self.sampled_at - timedelta(seconds=1)).isoformat()
        implied_speed = implied_speed_kmh(previous, injected)
        self.assertGreater(implied_speed, 80)
        self.assertGreaterEqual(implied_speed / 3.6, 300)
        self.assertLessEqual(implied_speed / 3.6, 500)

    def test_quality_decision_rejects_jumps_and_duplicates_but_reorders_recent_samples(self):
        jumped, _, _, _ = inject_anomalies(self.message, seed=37, rate=1.0)
        previous = dict(self.message)
        previous["timestamp"] = (self.sampled_at - timedelta(seconds=1)).isoformat()
        high_watermark = self.sampled_at + timedelta(seconds=10)

        gps_decision = classify_telemetry(
            jumped,
            high_watermark=high_watermark,
            previous_valid_message=previous,
        )
        reordered_decision = classify_telemetry(
            self.message,
            high_watermark=high_watermark,
            previous_valid_message=None,
        )
        too_late_decision = classify_telemetry(
            self.message,
            high_watermark=self.sampled_at + timedelta(seconds=31),
            previous_valid_message=None,
        )
        duplicate_decision = classify_telemetry(
            self.message,
            high_watermark=None,
            previous_valid_message=None,
            duplicate=True,
        )

        self.assertFalse(gps_decision["accepted"])
        self.assertIn("gps_jump", gps_decision["detections"])
        self.assertTrue(reordered_decision["accepted"])
        self.assertIn("out_of_order", reordered_decision["detections"])
        self.assertFalse(too_late_decision["accepted"])
        self.assertEqual(too_late_decision["handling"], "too_late")
        self.assertFalse(duplicate_decision["accepted"])
        self.assertEqual(duplicate_decision["detections"], ("duplicate",))

    def test_event_order_distinguishes_reorder_from_messages_beyond_watermark(self):
        high_water = self.sampled_at + timedelta(seconds=40)

        self.assertEqual(
            classify_event_order(high_water - timedelta(seconds=20), high_water),
            "out_of_order",
        )
        self.assertEqual(
            classify_event_order(high_water - timedelta(seconds=31), high_water),
            "too_late",
        )
        self.assertEqual(
            classify_event_order(high_water + timedelta(seconds=1), high_water),
            "on_time",
        )

    def test_quality_evaluation_reports_caught_missed_and_false_positives(self):
        manifest = [
            {"message_id": "gps-caught", "anomaly_type": "gps_jump", "injected_at": self.sampled_at},
            {"message_id": "gps-missed", "anomaly_type": "gps_jump", "injected_at": self.sampled_at},
            {"message_id": "duplicate-1", "anomaly_type": "duplicate", "injected_at": self.sampled_at},
        ]
        detections = [
            {"message_id": "gps-caught", "anomaly_type": "gps_jump", "event_timestamp": self.sampled_at},
            {"message_id": "gps-extra", "anomaly_type": "gps_jump", "event_timestamp": self.sampled_at},
            {"message_id": "duplicate-1", "anomaly_type": "duplicate", "event_timestamp": self.sampled_at},
        ]

        summaries = evaluate_quality(manifest, detections)
        gps = next(row for row in summaries if row["anomaly_type"] == "gps_jump")
        duplicate = next(row for row in summaries if row["anomaly_type"] == "duplicate")

        self.assertEqual(gps["injected_count"], 2)
        self.assertEqual(gps["caught_count"], 1)
        self.assertEqual(gps["missed_count"], 1)
        self.assertEqual(gps["false_positive_count"], 1)
        self.assertEqual(duplicate["injected_count"], 1)
        self.assertEqual(duplicate["caught_count"], 1)
        self.assertEqual(duplicate["missed_count"], 0)
        self.assertEqual(duplicate["false_positive_count"], 0)

    def test_quality_evaluation_emits_zero_rows_for_uninjected_types(self):
        summaries = evaluate_quality(
            [],
            [],
            quality_dates=[self.sampled_at.date().isoformat()],
        )

        self.assertEqual(
            {row["anomaly_type"] for row in summaries},
            set(ANOMALY_TYPES),
        )
        self.assertTrue(
            all(
                row["injected_count"] == 0
                and row["caught_count"] == 0
                and row["missed_count"] == 0
                and row["false_positive_count"] == 0
                for row in summaries
            )
        )


if __name__ == "__main__":
    unittest.main()
