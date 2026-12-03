import unittest
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from app.fleet_simulator import FleetSimulator, load_master_data


class FleetSimulatorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.master_data = load_master_data()

    def test_master_data_describes_the_synthetic_network_and_fleet(self):
        routes = self.master_data["routes"]
        vehicles = self.master_data["vehicles"]

        self.assertEqual(len(routes), 3)
        self.assertEqual(
            {route["route_id"] for route in routes},
            {"R01", "R02", "R03"},
        )
        self.assertTrue(
            all(
                len(route["directions"]) == 2
                and all(len(direction["stops"]) == 8 for direction in route["directions"])
                for route in routes
            )
        )
        self.assertEqual(len(vehicles), 25)
        self.assertCountEqual(
            [vehicle["route_id"] for vehicle in vehicles],
            ["R01"] * 9 + ["R02"] * 8 + ["R03"] * 8,
        )

    def test_each_tick_emits_one_complete_message_per_assigned_bus(self):
        simulator = FleetSimulator(self.master_data, seed=2026)
        sampled_at = datetime(2026, 11, 27, 4, 0, tzinfo=timezone.utc)

        messages = simulator.sample_at(sampled_at)

        self.assertEqual(len(messages), 25)
        self.assertEqual(len({message["vehicle_id"] for message in messages}), 25)
        self.assertTrue(
            all(
                message["device_type"] == "bus_telematics"
                and message["timestamp"] == "2026-11-27T04:00:00Z"
                and set(message["data"])
                == {
                    "lat",
                    "lon",
                    "speed_kmh",
                    "heading",
                    "passengers_in",
                    "passengers_out",
                    "occupancy",
                }
                and 0 <= message["data"]["speed_kmh"] <= 60
                and 0 <= message["data"]["heading"] < 360
                and 0 <= message["data"]["occupancy"] <= 80
                for message in messages
            )
        )

    def test_seed_reproduces_the_same_samples(self):
        sampled_at = datetime(2026, 11, 27, 4, 0, tzinfo=timezone.utc)

        first = FleetSimulator(self.master_data, seed=37).sample_at(sampled_at)
        second = FleetSimulator(self.master_data, seed=37).sample_at(sampled_at)

        self.assertEqual(first, second)

    def test_closed_service_publishes_stationary_positions_at_terminals(self):
        simulator = FleetSimulator(self.master_data, seed=2026)
        sampled_at = datetime(2026, 11, 27, 17, 0, tzinfo=timezone.utc)

        messages = simulator.sample_at(sampled_at)

        self.assertEqual(len(messages), 25)
        for message in messages:
            route = next(
                route
                for route in self.master_data["routes"]
                if route["route_id"] == message["route_id"]
            )
            terminal_coordinates = {
                tuple(direction["stops"][index]["coordinates"])
                for direction in route["directions"]
                for index in (0, -1)
            }
            position = (message["data"]["lon"], message["data"]["lat"])
            self.assertEqual(message["data"]["speed_kmh"], 0)
            self.assertIn(position, terminal_coordinates)

    def test_service_uses_wib_and_does_not_start_a_trip_at_closing_time(self):
        simulator = FleetSimulator(self.master_data, seed=2026)
        before_open = simulator.sample_at(
            datetime(2026, 11, 27, 21, 59, 59, tzinfo=timezone.utc)
        )
        self.assertTrue(all(message["service_status"] == "parked" for message in before_open))
        self.assertTrue(all(message["trip_id"] is None for message in before_open))

        at_close = simulator.sample_at(
            datetime(2026, 11, 27, 15, 0, tzinfo=timezone.utc)
        )
        local_zone = ZoneInfo("Asia/Jakarta")
        for message in at_close:
            if message["trip_id"] is None:
                continue
            departure = datetime.strptime(
                message["trip_id"].rsplit("-", 1)[-1],
                "%Y%m%dT%H%M%SZ",
            ).replace(tzinfo=timezone.utc)
            self.assertLess(departure.astimezone(local_zone).hour, 22)

        after_close = simulator.sample_at(
            datetime(2026, 11, 27, 15, 30, tzinfo=timezone.utc)
        )
        self.assertTrue(all(message["service_status"] == "parked" for message in after_close))
        self.assertTrue(all(message["data"]["speed_kmh"] == 0 for message in after_close))


if __name__ == "__main__":
    unittest.main()
