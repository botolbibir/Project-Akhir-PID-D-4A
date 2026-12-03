from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from math import atan2, ceil, cos, radians, sin, sqrt
from typing import Any


DEFAULT_STOP_GEOFENCE_METERS = 50.0
DEFAULT_LATE_TOLERANCE = 300.0
DEFAULT_CORRIDOR_ALERT_METERS = 200.0
DEFAULT_CORRIDOR_RECOVERY_METERS = 150.0


def _parse_timestamp(value: datetime | str) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _distance_meters(first: list[float], second: list[float]) -> float:
    longitude_1, latitude_1 = first
    longitude_2, latitude_2 = second
    latitude_delta = radians(latitude_2 - latitude_1)
    longitude_delta = radians(longitude_2 - longitude_1)
    haversine = (
        sin(latitude_delta / 2) ** 2
        + cos(radians(latitude_1))
        * cos(radians(latitude_2))
        * sin(longitude_delta / 2) ** 2
    )
    return 6_371_000 * 2 * atan2(sqrt(haversine), sqrt(1 - haversine))


def _distance_to_polyline_meters(
    point: list[float],
    coordinates: list[list[float]],
) -> float:
    longitude, latitude = point
    scale_x = 6_371_000 * cos(radians(latitude))
    scale_y = 6_371_000
    point_x = 0.0
    point_y = 0.0
    nearest_distance = float("inf")
    for first, second in zip(coordinates, coordinates[1:]):
        first_x = scale_x * radians(first[0] - longitude)
        first_y = scale_y * radians(first[1] - latitude)
        second_x = scale_x * radians(second[0] - longitude)
        second_y = scale_y * radians(second[1] - latitude)
        segment_x = second_x - first_x
        segment_y = second_y - first_y
        segment_length_squared = segment_x**2 + segment_y**2
        fraction = 0.0
        if segment_length_squared:
            fraction = max(
                0.0,
                min(
                    1.0,
                    -(
                        first_x * segment_x + first_y * segment_y
                    ) / segment_length_squared,
                ),
            )
        nearest_x = first_x + fraction * segment_x
        nearest_y = first_y + fraction * segment_y
        nearest_distance = min(
            nearest_distance,
            sqrt((point_x - nearest_x) ** 2 + (point_y - nearest_y) ** 2),
        )
    return nearest_distance


def _threshold(master_data: dict[str, Any], name: str, default: float) -> float:
    return next(
        (
            float(threshold["threshold_value"])
            for threshold in master_data.get("thresholds", [])
            if threshold["threshold_name"] == name
        ),
        default,
    )


def _scheduled_arrival(
    trip_id: str,
    stop: dict[str, Any],
    stops: list[dict[str, Any]],
    schedule: dict[str, Any],
) -> datetime:
    departure_token = trip_id.rsplit("-", 1)[-1]
    departure = datetime.strptime(departure_token, "%Y%m%dT%H%M%SZ").replace(
        tzinfo=timezone.utc
    )
    speed_meters_per_second = float(schedule["planned_speed_kmh"]) / 3.6
    travel_seconds = float(stop["distance_m"]) / speed_meters_per_second
    intermediate_stops_before = sum(
        1
        for earlier_stop in stops
        if 1 < int(earlier_stop["stop_sequence"]) < int(stop["stop_sequence"])
    )
    dwell_seconds = (
        intermediate_stops_before * int(schedule["planned_dwell_seconds"])
    )
    return departure + timedelta(seconds=travel_seconds + dwell_seconds)


def _new_vehicle_state(message: dict[str, Any]) -> dict[str, Any]:
    return {
        "trip_id": message.get("trip_id"),
        "last_event_timestamp": None,
        "off_route_candidate": None,
        "recovery_candidate": None,
        "off_corridor_alert": None,
        "next_stop_index": 0,
        "inside_stop_id": None,
        "current_visit": None,
        "arrival_candidate": None,
        "departure_candidate": None,
        "visited_stop_ids": [],
        "missed_stop_ids": [],
    }


def process_signature_batch(
    documents: list[dict[str, Any]],
    master_data: dict[str, Any],
    previous_state: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    """Derive idempotent stop-visit facts and next state from clean telemetry."""
    route_directions = {
        (route["route_id"], direction["direction_id"]): direction
        for route in master_data["routes"]
        for direction in route["directions"]
    }
    schedules = {
        (schedule["route_id"], schedule["direction_id"]): schedule
        for schedule in master_data["schedules"]
    }
    state_by_vehicle = deepcopy(previous_state)
    visits_by_id: dict[str, dict[str, Any]] = {}
    alerts_by_id: dict[str, dict[str, Any]] = {}
    stop_radius = _threshold(
        master_data, "stop_geofence_meters", DEFAULT_STOP_GEOFENCE_METERS
    )
    corridor_alert_meters = _threshold(
        master_data, "corridor_alert_meters", DEFAULT_CORRIDOR_ALERT_METERS
    )
    corridor_recovery_meters = _threshold(
        master_data, "corridor_recovery_meters", DEFAULT_CORRIDOR_RECOVERY_METERS
    )

    ordered_documents = sorted(
        documents,
        key=lambda document: (
            document["vehicle_id"],
            _parse_timestamp(document["event_timestamp"]),
            document.get("message_id", ""),
        ),
    )
    for message in ordered_documents:
        vehicle_id = message["vehicle_id"]
        event_timestamp = _parse_timestamp(message["event_timestamp"])
        state = state_by_vehicle.get(vehicle_id)
        if state is not None:
            last_timestamp = state.get("last_event_timestamp")
            if (
                last_timestamp is not None
                and event_timestamp <= _parse_timestamp(last_timestamp)
            ):
                continue
        if state is None or state.get("trip_id") != message.get("trip_id"):
            state = _new_vehicle_state(message)
            state_by_vehicle[vehicle_id] = state
        state["last_event_timestamp"] = event_timestamp.isoformat()

        if message.get("service_status") != "in_service" or not message.get("trip_id"):
            continue

        direction_key = (message["route_id"], message["direction_id"])
        direction = route_directions[direction_key]
        corridor_distance = _distance_to_polyline_meters(
            [message["longitude"], message["latitude"]],
            direction["geometry"],
        )
        active_alert = state.get("off_corridor_alert")
        if active_alert is None:
            if corridor_distance > corridor_alert_meters:
                candidate = state.get("off_route_candidate")
                if candidate is None:
                    state["off_route_candidate"] = {
                        "timestamp": event_timestamp.isoformat(),
                        "count": 1,
                    }
                else:
                    candidate["count"] += 1
                    if candidate["count"] >= 3:
                        started_at = _parse_timestamp(candidate["timestamp"])
                        alert_id = (
                            f"corridor:{vehicle_id}:{message['trip_id']}:"
                            f"{started_at.isoformat()}"
                        )
                        active_alert = {
                            "alert_id": alert_id,
                            "alert_type": "off_corridor",
                            "vehicle_id": vehicle_id,
                            "route_id": message["route_id"],
                            "direction_id": message["direction_id"],
                            "trip_id": message["trip_id"],
                            "visit_id": None,
                            "status": "active",
                            "started_at": started_at,
                            "resolved_at": None,
                            "details": {
                                "distance_meters": round(corridor_distance, 1)
                            },
                        }
                        state["off_corridor_alert"] = active_alert
                        state["off_route_candidate"] = None
                        alerts_by_id[alert_id] = active_alert
            else:
                state["off_route_candidate"] = None
        elif corridor_distance <= corridor_recovery_meters:
            candidate = state.get("recovery_candidate")
            if candidate is None:
                state["recovery_candidate"] = {
                    "timestamp": event_timestamp.isoformat(),
                    "count": 1,
                }
            else:
                candidate["count"] += 1
                if candidate["count"] >= 3:
                    resolved_alert = dict(active_alert)
                    resolved_alert["status"] = "resolved"
                    resolved_alert["resolved_at"] = _parse_timestamp(
                        candidate["timestamp"]
                    )
                    resolved_alert["details"] = {
                        **active_alert["details"],
                        "recovery_distance_meters": round(corridor_distance, 1),
                    }
                    alerts_by_id[resolved_alert["alert_id"]] = resolved_alert
                    state["off_corridor_alert"] = None
                    state["recovery_candidate"] = None
        else:
            state["recovery_candidate"] = None

        stops = direction["stops"]
        if not stops:
            continue
        schedule = schedules[direction_key]
        next_stop_index = min(int(state["next_stop_index"]), len(stops) - 1)
        missed_stop_ids = set(state.setdefault("missed_stop_ids", []))
        visited_stop_ids = set(state.setdefault("visited_stop_ids", []))
        for stop in stops:
            stop_id = stop["stop_id"]
            if (
                stop_id in visited_stop_ids
                or stop_id == state.get("inside_stop_id")
                or stop_id in missed_stop_ids
            ):
                continue
            scheduled_arrival = _scheduled_arrival(
                message["trip_id"], stop, stops, schedule
            )
            if (
                event_timestamp - scheduled_arrival
            ).total_seconds() > DEFAULT_LATE_TOLERANCE:
                visit_id = f"{message['trip_id']}:{stop_id}"
                visits_by_id[visit_id] = {
                    "visit_id": visit_id,
                    "vehicle_id": vehicle_id,
                    "route_id": message["route_id"],
                    "direction_id": message["direction_id"],
                    "trip_id": message["trip_id"],
                    "stop_id": stop_id,
                    "scheduled_arrival_at": scheduled_arrival,
                    "arrival_at": None,
                    "departure_at": None,
                    "status": "missed",
                    "lateness_seconds": None,
                }
                missed_stop_ids.add(stop_id)
        state["missed_stop_ids"] = sorted(missed_stop_ids)

        inside_stop_id = state.get("inside_stop_id")
        if inside_stop_id is not None:
            stop = stops[next_stop_index]
            distance = _distance_meters(
                [message["longitude"], message["latitude"]],
                stop["coordinates"],
            )
            if distance > stop_radius:
                candidate = state.get("departure_candidate")
                if candidate is None:
                    state["departure_candidate"] = {
                        "timestamp": event_timestamp.isoformat(),
                        "count": 1,
                    }
                else:
                    candidate["count"] += 1
                    if candidate["count"] >= 2:
                        visit_id = f"{message['trip_id']}:{stop['stop_id']}"
                        current_visit = dict(state["current_visit"])
                        for timestamp_field in (
                            "scheduled_arrival_at",
                            "arrival_at",
                            "departure_at",
                        ):
                            if current_visit[timestamp_field] is not None:
                                current_visit[timestamp_field] = _parse_timestamp(
                                    current_visit[timestamp_field]
                                )
                        current_visit["departure_at"] = _parse_timestamp(
                            candidate["timestamp"]
                        )
                        visit = visits_by_id.setdefault(
                            visit_id,
                            current_visit,
                        )
                        visit["departure_at"] = current_visit["departure_at"]
                        if stop["stop_id"] not in visited_stop_ids:
                            visited_stop_ids.add(stop["stop_id"])
                            state["visited_stop_ids"] = sorted(visited_stop_ids)
                        state["inside_stop_id"] = None
                        state["current_visit"] = None
                        state["departure_candidate"] = None
                        state["next_stop_index"] = min(
                            next_stop_index + 1, len(stops) - 1
                        )
            else:
                state["departure_candidate"] = None
            continue

        if next_stop_index >= len(stops):
            continue
        stop = stops[next_stop_index]
        if stop["stop_id"] in visited_stop_ids:
            continue
        distance = _distance_meters(
            [message["longitude"], message["latitude"]],
            stop["coordinates"],
        )
        if distance <= stop_radius:
            candidate = state.get("arrival_candidate")
            if candidate is None:
                state["arrival_candidate"] = {
                    "stop_id": stop["stop_id"],
                    "timestamp": event_timestamp.isoformat(),
                    "count": 1,
                }
            elif candidate["stop_id"] == stop["stop_id"]:
                candidate["count"] += 1
                if candidate["count"] >= 2:
                    scheduled_arrival = _scheduled_arrival(
                        message["trip_id"], stop, stops, schedule
                    )
                    actual_arrival = _parse_timestamp(candidate["timestamp"])
                    lateness_seconds = (
                        actual_arrival - scheduled_arrival
                    ).total_seconds()
                    visit_id = f"{message['trip_id']}:{stop['stop_id']}"
                    visit = {
                        "visit_id": visit_id,
                        "vehicle_id": vehicle_id,
                        "route_id": message["route_id"],
                        "direction_id": message["direction_id"],
                        "trip_id": message["trip_id"],
                        "stop_id": stop["stop_id"],
                        "scheduled_arrival_at": scheduled_arrival,
                        "arrival_at": actual_arrival,
                        "departure_at": None,
                        "status": (
                            "late"
                            if lateness_seconds > DEFAULT_LATE_TOLERANCE
                            else "on_time"
                        ),
                        "lateness_seconds": max(0, ceil(lateness_seconds)),
                    }
                    visits_by_id[visit_id] = visit
                    if stop["stop_id"] not in visited_stop_ids:
                        visited_stop_ids.add(stop["stop_id"])
                        state["visited_stop_ids"] = sorted(visited_stop_ids)
                    if lateness_seconds > DEFAULT_LATE_TOLERANCE:
                        alert_id = f"late:{visit_id}"
                        alerts_by_id[alert_id] = {
                            "alert_id": alert_id,
                            "alert_type": "late_arrival",
                            "vehicle_id": vehicle_id,
                            "route_id": message["route_id"],
                            "direction_id": message["direction_id"],
                            "trip_id": message["trip_id"],
                            "visit_id": visit_id,
                            "status": "detected",
                            "started_at": actual_arrival,
                            "resolved_at": None,
                            "details": {
                                "stop_id": stop["stop_id"],
                                "lateness_seconds": ceil(lateness_seconds),
                            },
                        }
                    state["inside_stop_id"] = stop["stop_id"]
                    state["current_visit"] = dict(visit)
                    state["arrival_candidate"] = None
        else:
            state["arrival_candidate"] = None

    return {
        "stop_visits": list(visits_by_id.values()),
        "alerts": list(alerts_by_id.values()),
        "state_by_vehicle": state_by_vehicle,
    }
