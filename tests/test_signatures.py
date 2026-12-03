import json
import unittest
from datetime import datetime, timedelta, timezone

from app.signatures import process_signature_batch


class SignatureBatchTests(unittest.TestCase):
    def setUp(self):
        self.departure = datetime(2026, 11, 30, 5, 0, tzinfo=timezone.utc)
        self.master_data = {
            "routes": [
                {
                    "route_id": "R01",
                    "directions": [
                        {
                            "direction_id": "OUT",
                            "geometry": [[0.0, 0.0], [0.02, 0.0]],
                            "stops": [
                                {
                                    "stop_id": "R01-OUT-S01",
                                    "stop_sequence": 1,
                                    "coordinates": [0.0, 0.0],
                                    "distance_m": 0.0,
                                },
                                {
                                    "stop_id": "R01-OUT-S02",
                                    "stop_sequence": 2,
                                    "coordinates": [0.01, 0.0],
                                    "distance_m": 1112.0,
                                },
                            ],
                        }
                    ],
                }
            ],
            "schedules": [
                {
                    "route_id": "R01",
                    "direction_id": "OUT",
                    "planned_speed_kmh": 20.0,
                    "planned_dwell_seconds": 30,
                    "timezone": "UTC",
                }
            ],
            "thresholds": [
                {"threshold_name": "stop_geofence_meters", "threshold_value": 50},
                {"threshold_name": "corridor_alert_meters", "threshold_value": 200},
            ],
        }

    def message(
        self,
        sampled_at,
        longitude,
        *,
        latitude=0.0,
        status="in_service",
        trip_id="R01-OUT-BUS-001-20261130T050000Z",
    ):
        return {
            "message_id": f"TEL-001:{sampled_at.isoformat()}",
            "vehicle_id": "BUS-001",
            "route_id": "R01",
            "direction_id": "OUT",
            "trip_id": trip_id,
            "service_status": status,
            "event_timestamp": sampled_at,
            "latitude": latitude,
            "longitude": longitude,
            "speed_kmh": 20.0,
        }

    @staticmethod
    def restore_state(state):
        return json.loads(
            json.dumps(
                state,
                default=lambda value: value.isoformat()
                if isinstance(value, datetime)
                else value,
            )
        )

    def test_stop_arrival_uses_first_of_two_confirming_samples_once(self):
        first_inside = self.departure + timedelta(seconds=1)

        result = process_signature_batch(
            [
                self.message(first_inside, 0.0),
                self.message(first_inside + timedelta(seconds=1), 0.0),
                self.message(first_inside + timedelta(seconds=2), 0.0),
            ],
            self.master_data,
            {},
        )

        arrivals = [
            visit for visit in result["stop_visits"]
            if visit["stop_id"] == "R01-OUT-S01"
        ]
        self.assertEqual(len(arrivals), 1)
        self.assertEqual(arrivals[0]["arrival_at"], first_inside)
        self.assertEqual(arrivals[0]["status"], "on_time")

    def test_late_alert_requires_more_than_five_minutes_and_is_unique_per_visit(self):
        on_time_result = process_signature_batch(
            [
                self.message(self.departure + timedelta(seconds=300), 0.0),
                self.message(self.departure + timedelta(seconds=301), 0.0),
            ],
            self.master_data,
            {},
        )
        self.assertEqual(on_time_result["stop_visits"][0]["status"], "on_time")
        self.assertEqual(on_time_result["alerts"], [])

        late_result = process_signature_batch(
            [
                self.message(self.departure + timedelta(seconds=301), 0.0),
                self.message(self.departure + timedelta(seconds=302), 0.0),
                self.message(self.departure + timedelta(seconds=303), 0.0),
            ],
            self.master_data,
            {},
        )
        self.assertEqual(late_result["stop_visits"][0]["status"], "late")
        self.assertEqual(len(late_result["alerts"]), 1)
        self.assertEqual(
            late_result["alerts"][0]["alert_id"],
            f"late:{late_result['stop_visits'][0]['visit_id']}",
        )

    def test_missed_visit_is_replaced_by_late_when_the_bus_eventually_arrives(self):
        missed_result = process_signature_batch(
            [
                self.message(self.departure + timedelta(seconds=301), 0.001),
                self.message(self.departure + timedelta(seconds=302), 0.001),
            ],
            self.master_data,
            {},
        )
        self.assertEqual(len(missed_result["stop_visits"]), 1)
        missed_visit = missed_result["stop_visits"][0]
        self.assertEqual(missed_visit["status"], "missed")
        self.assertIsNone(missed_visit["arrival_at"])
        self.assertEqual(missed_result["alerts"], [])

        eventual_arrival = process_signature_batch(
            [
                self.message(self.departure + timedelta(seconds=303), 0.0),
                self.message(self.departure + timedelta(seconds=304), 0.0),
            ],
            self.master_data,
            self.restore_state(missed_result["state_by_vehicle"]),
        )
        self.assertEqual(len(eventual_arrival["stop_visits"]), 1)
        self.assertEqual(eventual_arrival["stop_visits"][0]["visit_id"], missed_visit["visit_id"])
        self.assertEqual(eventual_arrival["stop_visits"][0]["status"], "late")
        self.assertEqual(len(eventual_arrival["alerts"]), 1)

    def test_corridor_alert_debounces_activation_and_recovery(self):
        first_outside = self.departure + timedelta(seconds=1)
        confirmation_result = process_signature_batch(
            [
                self.message(first_outside, 0.003, latitude=0.003),
                self.message(
                    first_outside + timedelta(seconds=1), 0.003, latitude=0.003
                ),
            ],
            self.master_data,
            {},
        )
        self.assertEqual(confirmation_result["alerts"], [])

        outside_result = process_signature_batch(
            [
                self.message(
                    first_outside + timedelta(seconds=2), 0.003, latitude=0.003
                )
            ],
            self.master_data,
            confirmation_result["state_by_vehicle"],
        )
        self.assertEqual(len(outside_result["alerts"]), 1)
        active_alert = outside_result["alerts"][0]
        self.assertEqual(active_alert["alert_type"], "off_corridor")
        self.assertEqual(active_alert["status"], "active")
        self.assertEqual(active_alert["started_at"], first_outside)

        first_recovery = first_outside + timedelta(seconds=3)
        recovered_result = process_signature_batch(
            [
                self.message(first_recovery, 0.001, latitude=0.001),
                self.message(
                    first_recovery + timedelta(seconds=1), 0.001, latitude=0.001
                ),
                self.message(
                    first_recovery + timedelta(seconds=2), 0.001, latitude=0.001
                ),
            ],
            self.master_data,
            self.restore_state(outside_result["state_by_vehicle"]),
        )
        self.assertEqual(len(recovered_result["alerts"]), 1)
        self.assertEqual(recovered_result["alerts"][0]["alert_id"], active_alert["alert_id"])
        self.assertEqual(recovered_result["alerts"][0]["status"], "resolved")
        self.assertEqual(recovered_result["alerts"][0]["resolved_at"], first_recovery)

    def test_corridor_threshold_is_strict_and_recovery_threshold_is_inclusive(self):
        first_near_route = self.departure + timedelta(seconds=1)
        near_route_result = process_signature_batch(
            [
                self.message(
                    first_near_route + timedelta(seconds=index),
                    0.003,
                    latitude=0.00179,
                )
                for index in range(3)
            ],
            self.master_data,
            {},
        )
        self.assertEqual(near_route_result["alerts"], [])

        first_outside = first_near_route + timedelta(seconds=3)
        outside_result = process_signature_batch(
            [
                self.message(
                    first_outside + timedelta(seconds=index),
                    0.003,
                    latitude=0.00181,
                )
                for index in range(3)
            ],
            self.master_data,
            near_route_result["state_by_vehicle"],
        )
        self.assertEqual(len(outside_result["alerts"]), 1)

        first_above_recovery = first_outside + timedelta(seconds=3)
        above_recovery_result = process_signature_batch(
            [
                self.message(
                    first_above_recovery + timedelta(seconds=index),
                    0.003,
                    latitude=0.00135,
                )
                for index in range(3)
            ],
            self.master_data,
            self.restore_state(outside_result["state_by_vehicle"]),
        )
        self.assertEqual(above_recovery_result["alerts"], [])

        first_within_recovery = first_above_recovery + timedelta(seconds=3)
        recovery_confirmation = process_signature_batch(
            [
                self.message(
                    first_within_recovery + timedelta(seconds=index),
                    0.003,
                    latitude=0.00134,
                )
                for index in range(2)
            ],
            self.master_data,
            self.restore_state(above_recovery_result["state_by_vehicle"]),
        )
        self.assertEqual(recovery_confirmation["alerts"], [])
        recovered_result = process_signature_batch(
            [
                self.message(
                    first_within_recovery + timedelta(seconds=2),
                    0.003,
                    latitude=0.00134,
                )
            ],
            self.master_data,
            self.restore_state(recovery_confirmation["state_by_vehicle"]),
        )
        self.assertEqual(recovered_result["alerts"][0]["status"], "resolved")
        self.assertEqual(
            recovered_result["alerts"][0]["resolved_at"],
            first_within_recovery,
        )

    def test_stop_departure_uses_first_of_two_confirming_samples(self):
        first_inside = self.departure + timedelta(seconds=1)
        first_outside = self.departure + timedelta(seconds=3)

        arrival_result = process_signature_batch(
            [
                self.message(first_inside, 0.0),
                self.message(first_inside + timedelta(seconds=1), 0.0),
            ],
            self.master_data,
            {},
        )
        departure_result = process_signature_batch(
            [
                self.message(first_outside, 0.001),
                self.message(first_outside + timedelta(seconds=1), 0.001),
            ],
            self.master_data,
            self.restore_state(arrival_result["state_by_vehicle"]),
        )

        visit = departure_result["stop_visits"][0]
        self.assertEqual(visit["arrival_at"], first_inside)
        self.assertEqual(visit["departure_at"], first_outside)

    def test_stop_geofence_uses_the_fifty_meter_haversine_radius(self):
        first_outside = self.departure + timedelta(seconds=1)
        first_inside = self.departure + timedelta(seconds=2)

        result = process_signature_batch(
            [
                self.message(first_outside, 0.0, latitude=0.00046),
                self.message(first_inside, 0.0, latitude=0.00044),
                self.message(first_inside + timedelta(seconds=1), 0.0, latitude=0.00044),
            ],
            self.master_data,
            {},
        )

        self.assertEqual(len(result["stop_visits"]), 1)
        self.assertEqual(result["stop_visits"][0]["arrival_at"], first_inside)

    def test_parked_signatures_are_suppressed_and_resume_in_service(self):
        first_parked = self.departure + timedelta(seconds=1)
        active_before_park = process_signature_batch(
            [self.message(first_parked, 0.0)],
            self.master_data,
            {},
        )
        parked_result = process_signature_batch(
            [
                self.message(
                    first_parked + timedelta(seconds=index),
                    0.003,
                    latitude=0.003,
                    status="parked",
                    trip_id=None,
                )
                for index in range(1, 4)
            ],
            self.master_data,
            active_before_park["state_by_vehicle"],
        )
        self.assertEqual(parked_result["alerts"], [])
        self.assertEqual(parked_result["stop_visits"], [])

        stale_result = process_signature_batch(
            [self.message(first_parked, 0.0)],
            self.master_data,
            parked_result["state_by_vehicle"],
        )
        self.assertEqual(stale_result["alerts"], [])
        self.assertEqual(
            stale_result["state_by_vehicle"]["BUS-001"]["last_event_timestamp"],
            (first_parked + timedelta(seconds=3)).isoformat(),
        )

        first_active = first_parked + timedelta(seconds=4)
        active_result = process_signature_batch(
            [
                self.message(
                    first_active + timedelta(seconds=index),
                    0.003,
                    latitude=0.003,
                )
                for index in range(3)
            ],
            self.master_data,
            parked_result["state_by_vehicle"],
        )
        self.assertEqual(len(active_result["alerts"]), 1)
        self.assertEqual(active_result["alerts"][0]["status"], "active")


if __name__ == "__main__":
    unittest.main()
