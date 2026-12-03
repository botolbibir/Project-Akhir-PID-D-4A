import unittest
from datetime import datetime, timedelta, timezone

from app.fleet_simulator import load_master_data
from app.historical_backfill import (
    DEFAULT_BACKFILL_DURATION,
    iter_backfill_batches,
)


class HistoricalBackfillTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.master_data = load_master_data()

    def test_seeded_backfill_emits_each_bus_once_per_tick_in_bounded_batches(self):
        start_at = datetime(2026, 11, 27, 0, 0, tzinfo=timezone.utc)

        batches = list(
            iter_backfill_batches(
                self.master_data,
                start_at,
                duration=timedelta(seconds=2),
                batch_size=25,
                seed=37,
            )
        )
        repeated_batches = list(
            iter_backfill_batches(
                self.master_data,
                start_at,
                duration=timedelta(seconds=2),
                batch_size=25,
                seed=37,
            )
        )

        messages = [message for batch in batches for message in batch]
        self.assertEqual([len(batch) for batch in batches], [25, 25])
        self.assertEqual(batches, repeated_batches)
        self.assertEqual(len(messages), 50)
        self.assertEqual(len({message["message_id"] for message in messages}), 50)
        self.assertEqual(
            {
                timestamp: sum(message["timestamp"] == timestamp for message in messages)
                for timestamp in {message["timestamp"] for message in messages}
            },
            {
                "2026-11-27T00:00:00Z": 25,
                "2026-11-27T00:00:01Z": 25,
            },
        )
        self.assertTrue(all(len(batch) <= 25 for batch in batches))

    def test_default_backfill_has_seven_days_of_twenty_five_bus_samples(self):
        self.assertEqual(DEFAULT_BACKFILL_DURATION, timedelta(days=7))
        self.assertEqual(
            len(self.master_data["vehicles"])
            * int(DEFAULT_BACKFILL_DURATION.total_seconds()),
            15_120_000,
        )


if __name__ == "__main__":
    unittest.main()
