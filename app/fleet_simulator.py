from __future__ import annotations

import hashlib
import math
import random
from datetime import datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

from app.master_data import load_master_data
from app.telemetry import create_sample_message


BANDUNG_TIMEZONE = ZoneInfo("Asia/Jakarta")


def _distance_meters(first: list[float], second: list[float]) -> float:
    longitude_1, latitude_1 = first
    longitude_2, latitude_2 = second
    latitude_delta = math.radians(latitude_2 - latitude_1)
    longitude_delta = math.radians(longitude_2 - longitude_1)
    haversine = (
        math.sin(latitude_delta / 2) ** 2
        + math.cos(math.radians(latitude_1))
        * math.cos(math.radians(latitude_2))
        * math.sin(longitude_delta / 2) ** 2
    )
    return 6_371_000 * 2 * math.atan2(math.sqrt(haversine), math.sqrt(1 - haversine))


def _cumulative_distances(geometry: list[list[float]]) -> list[float]:
    distances = [0.0]
    for first, second in zip(geometry, geometry[1:]):
        distances.append(distances[-1] + _distance_meters(first, second))
    return distances


def _point_at_distance(
    geometry: list[list[float]],
    distances: list[float],
    distance: float,
) -> list[float]:
    if distance <= 0:
        return list(geometry[0])
    if distance >= distances[-1]:
        return list(geometry[-1])
    for index in range(1, len(geometry)):
        if distances[index] >= distance:
            segment_length = distances[index] - distances[index - 1]
            fraction = (distance - distances[index - 1]) / segment_length
            first = geometry[index - 1]
            second = geometry[index]
            return [
                first[0] + (second[0] - first[0]) * fraction,
                first[1] + (second[1] - first[1]) * fraction,
            ]
    return list(geometry[-1])


def _heading_at_distance(geometry: list[list[float]], distances: list[float], distance: float) -> float:
    for index in range(1, len(geometry)):
        if distances[index] >= distance:
            first = geometry[index - 1]
            second = geometry[index]
            latitude_1 = math.radians(first[1])
            latitude_2 = math.radians(second[1])
            longitude_delta = math.radians(second[0] - first[0])
            y = math.sin(longitude_delta) * math.cos(latitude_2)
            x = (
                math.cos(latitude_1) * math.sin(latitude_2)
                - math.sin(latitude_1) * math.cos(latitude_2) * math.cos(longitude_delta)
            )
            return math.degrees(math.atan2(y, x)) % 360
    return 0.0


class FleetSimulator:
    def __init__(self, master_data: dict[str, Any] | None = None, *, seed: int = 2026):
        self.master_data = master_data or load_master_data()
        self.seed = seed
        self.routes = {
            route["route_id"]: {
                **route,
                "directions_by_id": {
                    direction["direction_id"]: {
                        **direction,
                        "cumulative_distances": _cumulative_distances(
                            direction["geometry"]
                        ),
                    }
                    for direction in route["directions"]
                },
            }
            for route in self.master_data["routes"]
        }
        self.schedules = {
            (schedule["route_id"], schedule["direction_id"]): schedule
            for schedule in self.master_data["schedules"]
        }

    def _random_for(self, *parts: object) -> random.Random:
        seed_material = ":".join([str(self.seed), *(str(part) for part in parts)])
        digest = hashlib.sha256(seed_material.encode("utf-8")).digest()
        return random.Random(int.from_bytes(digest[:8], "big"))

    @staticmethod
    def _trip_id(
        vehicle_id: str,
        route_id: str,
        direction_id: str,
        departure: datetime,
    ) -> str:
        utc_departure = departure.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        return f"{route_id}-{direction_id}-{vehicle_id}-{utc_departure}"

    def _trip_speed(
        self,
        vehicle_id: str,
        route: dict[str, Any],
        planned_speed_kmh: float,
        departure: datetime,
    ) -> float:
        local_departure = departure.astimezone(BANDUNG_TIMEZONE)
        local_time = local_departure.time()
        if (7 <= local_time.hour < 9) or (16 <= local_time.hour < 19):
            time_factor = 0.65
        else:
            time_factor = 1.0
        noise = self._random_for(vehicle_id, departure.isoformat()).uniform(0.9, 1.1)
        return min(
            60.0,
            planned_speed_kmh * time_factor * route["speed_factor"] * noise,
        )

    def _trip_duration(
        self,
        direction: dict[str, Any],
        speed_kmh: float,
        planned_dwell_seconds: int,
    ) -> float:
        distances = direction["cumulative_distances"]
        route_distance = distances[-1]
        intermediate_stop_count = len(direction["stops"]) - 2
        return route_distance / (speed_kmh * 1000 / 3600) + (
            intermediate_stop_count * planned_dwell_seconds
        )

    @staticmethod
    def _next_departure_slot(
        ready_at: datetime,
        service_start: datetime,
        headway_minutes: int,
    ) -> datetime:
        headway_seconds = headway_minutes * 60
        elapsed_seconds = (ready_at - service_start).total_seconds()
        slot = max(0, math.ceil(elapsed_seconds / headway_seconds))
        return service_start + timedelta(seconds=slot * headway_seconds)

    def _position_during_trip(
        self,
        direction: dict[str, Any],
        elapsed_seconds: float,
        speed_kmh: float,
        planned_dwell_seconds: int,
    ) -> tuple[list[float], float]:
        geometry = direction["geometry"]
        distances = direction["cumulative_distances"]
        stops = direction["stops"]
        meters_per_second = speed_kmh * 1000 / 3600
        distance_travelled = 0.0
        remaining_time = elapsed_seconds

        for stop in stops[1:]:
            next_stop_distance = float(stop["distance_m"])
            segment_distance = next_stop_distance - distance_travelled
            segment_seconds = segment_distance / meters_per_second
            if remaining_time < segment_seconds:
                current_distance = distance_travelled + remaining_time * meters_per_second
                return (
                    _point_at_distance(geometry, distances, current_distance),
                    _heading_at_distance(geometry, distances, current_distance),
                )

            remaining_time -= segment_seconds
            distance_travelled = next_stop_distance
            if stop["is_terminal"]:
                return list(stop["coordinates"]), _heading_at_distance(
                    geometry,
                    distances,
                    distance_travelled,
                )
            if remaining_time < planned_dwell_seconds:
                return list(stop["coordinates"]), _heading_at_distance(
                    geometry,
                    distances,
                    distance_travelled,
                )
            remaining_time -= planned_dwell_seconds

        return list(geometry[-1]), _heading_at_distance(
            geometry,
            distances,
            distances[-1],
        )

    def _vehicle_sample(
        self,
        vehicle: dict[str, Any],
        sampled_at: datetime,
    ) -> dict[str, Any]:
        route = self.routes[vehicle["route_id"]]
        directions = route["directions_by_id"]
        local_sample = sampled_at.astimezone(BANDUNG_TIMEZONE)
        initial_schedule = self.schedules[
            (vehicle["route_id"], vehicle["initial_direction_id"])
        ]
        service_start = datetime.combine(
            local_sample.date(),
            time.fromisoformat(initial_schedule["service_start"]),
            tzinfo=BANDUNG_TIMEZONE,
        )
        headway_minutes = initial_schedule["headway_minutes"]
        first_departure = service_start + timedelta(
            minutes=vehicle["direction_rank"] * headway_minutes
        )
        direction_id = vehicle["initial_direction_id"]
        last_terminal = list(directions[direction_id]["geometry"][0])

        if sampled_at < first_departure:
            return self._message(
                vehicle,
                sampled_at,
                direction_id,
                last_terminal,
                0.0,
                0.0,
                None,
                "parked",
            )

        departure = first_departure
        for _ in range(100):
            direction = directions[direction_id]
            schedule = self.schedules[(vehicle["route_id"], direction_id)]
            speed = self._trip_speed(
                vehicle["vehicle_id"],
                route,
                schedule["planned_speed_kmh"],
                departure,
            )
            duration_seconds = self._trip_duration(
                direction,
                speed,
                schedule["planned_dwell_seconds"],
            )
            trip_end = departure + timedelta(seconds=duration_seconds)
            trip_id = self._trip_id(
                vehicle["vehicle_id"],
                vehicle["route_id"],
                direction_id,
                departure,
            )

            if sampled_at < trip_end:
                position, heading = self._position_during_trip(
                    direction,
                    (sampled_at - departure).total_seconds(),
                    speed,
                    schedule["planned_dwell_seconds"],
                )
                on_stop = any(
                    stop["stop_sequence"] not in (1, len(direction["stops"]))
                    and stop["coordinates"] == position
                    for stop in direction["stops"]
                )
                return self._message(
                    vehicle,
                    sampled_at,
                    direction_id,
                    position,
                    0.0 if on_stop else speed,
                    heading,
                    trip_id,
                    "in_service",
                )

            last_terminal = list(direction["geometry"][-1])
            ready_at = trip_end + timedelta(
                seconds=schedule["terminal_layover_seconds"]
            )
            if sampled_at < ready_at:
                return self._message(
                    vehicle,
                    sampled_at,
                    direction_id,
                    last_terminal,
                    0.0,
                    _heading_at_distance(
                        direction["geometry"],
                        direction["cumulative_distances"],
                        direction["cumulative_distances"][-1],
                    ),
                    trip_id,
                    "layover",
                )

            direction_id = "IN" if direction_id == "OUT" else "OUT"
            next_direction = directions[direction_id]
            next_schedule = self.schedules[(vehicle["route_id"], direction_id)]
            next_service_start = datetime.combine(
                local_sample.date(),
                time.fromisoformat(next_schedule["service_start"]),
                tzinfo=BANDUNG_TIMEZONE,
            )
            next_service_end = datetime.combine(
                local_sample.date(),
                time.fromisoformat(next_schedule["service_end"]),
                tzinfo=BANDUNG_TIMEZONE,
            )
            departure = max(ready_at, next_service_start)
            if departure >= next_service_end:
                return self._message(
                    vehicle,
                    sampled_at,
                    direction_id,
                    last_terminal,
                    0.0,
                    0.0,
                    trip_id,
                    "parked",
                )
            last_terminal = list(next_direction["geometry"][0])

        raise RuntimeError(f"Could not resolve a service state for {vehicle['vehicle_id']}")

    @staticmethod
    def _message(
        vehicle: dict[str, Any],
        sampled_at: datetime,
        direction_id: str,
        position: list[float],
        speed_kmh: float,
        heading: float,
        trip_id: str | None,
        service_status: str,
    ) -> dict[str, Any]:
        occupancy = 18
        message = create_sample_message(
            vehicle_id=vehicle["vehicle_id"],
            route_id=vehicle["route_id"],
            sampled_at=sampled_at,
            direction_id=direction_id,
            latitude=position[1],
            longitude=position[0],
            speed_kmh=speed_kmh,
            heading=heading,
            occupancy=occupancy,
            trip_id=trip_id,
            service_status=service_status,
        )
        message["device_id"] = vehicle["device_id"]
        message["trip_id"] = trip_id
        return message

    def sample_at(self, sampled_at: datetime) -> list[dict[str, Any]]:
        if sampled_at.tzinfo is None:
            raise ValueError("sampled_at must include a timezone")
        return [
            self._vehicle_sample(vehicle, sampled_at)
            for vehicle in self.master_data["vehicles"]
        ]
