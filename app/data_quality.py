from __future__ import annotations

import hashlib
import math
import random
from collections import defaultdict
from copy import deepcopy
from datetime import datetime, timezone
from typing import Any, Iterable


ANOMALY_TYPES = ("gps_jump", "out_of_order", "duplicate")
DEFAULT_ANOMALY_RATE = 0.0002
OUT_OF_ORDER_WATERMARK_SECONDS = 30
GPS_JUMP_MIN_METERS = 300
GPS_JUMP_MAX_METERS = 500
GPS_JUMP_SPEED_LIMIT_KMH = 80


def _random_for(seed: int, message_id: str, anomaly_type: str) -> random.Random:
    material = f"{seed}:{message_id}:{anomaly_type}".encode("utf-8")
    digest = hashlib.sha256(material).digest()
    return random.Random(int.from_bytes(digest[:8], "big"))


def _selected(seed: int, message_id: str, anomaly_type: str, rate: float) -> bool:
    if not 0 <= rate <= 1:
        raise ValueError("anomaly rate must be between 0 and 1")
    if rate == 1:
        return True
    if rate == 0:
        return False
    material = f"{seed}:{message_id}:{anomaly_type}".encode("utf-8")
    value = int.from_bytes(hashlib.sha256(material).digest()[:8], "big")
    return value < int(rate * (1 << 64))


def _offset_coordinate(
    latitude: float,
    longitude: float,
    distance_meters: float,
    bearing_degrees: float,
) -> tuple[float, float]:
    earth_radius_meters = 6_371_000
    angular_distance = distance_meters / earth_radius_meters
    bearing = math.radians(bearing_degrees)
    latitude_radians = math.radians(latitude)
    longitude_radians = math.radians(longitude)
    target_latitude = math.asin(
        math.sin(latitude_radians) * math.cos(angular_distance)
        + math.cos(latitude_radians) * math.sin(angular_distance) * math.cos(bearing)
    )
    target_longitude = longitude_radians + math.atan2(
        math.sin(bearing) * math.sin(angular_distance) * math.cos(latitude_radians),
        math.cos(angular_distance) - math.sin(latitude_radians) * math.sin(target_latitude),
    )
    return math.degrees(target_latitude), math.degrees(target_longitude)


def inject_anomalies(
    message: dict[str, Any],
    *,
    seed: int,
    rate: float = DEFAULT_ANOMALY_RATE,
) -> tuple[dict[str, Any], int, tuple[str, ...], list[dict[str, Any]]]:
    message_id = message["message_id"]
    anomaly_types = tuple(
        anomaly_type
        for anomaly_type in ANOMALY_TYPES
        if _selected(seed, message_id, anomaly_type, rate)
    )
    injected = deepcopy(message)

    if "gps_jump" in anomaly_types:
        rng = _random_for(seed, message_id, "gps_jump")
        distance = rng.uniform(GPS_JUMP_MIN_METERS, GPS_JUMP_MAX_METERS)
        bearing = rng.uniform(0, 360)
        injected["data"]["lat"], injected["data"]["lon"] = _offset_coordinate(
            float(message["data"]["lat"]),
            float(message["data"]["lon"]),
            distance,
            bearing,
        )

    delay_seconds = 0
    if "out_of_order" in anomaly_types:
        delay_seconds = _random_for(seed, message_id, "out_of_order").randint(1, 15)

    manifest = [
        {
            "message_id": message_id,
            "vehicle_id": message["vehicle_id"],
            "anomaly_type": anomaly_type,
            "event_timestamp": message["timestamp"],
        }
        for anomaly_type in anomaly_types
    ]
    return injected, delay_seconds, anomaly_types, manifest


def _parse_timestamp(value: datetime | str) -> datetime:
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        parsed = value
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def implied_speed_kmh(first: dict[str, Any], second: dict[str, Any]) -> float:
    first_timestamp = _parse_timestamp(first["timestamp"])
    second_timestamp = _parse_timestamp(second["timestamp"])
    elapsed_seconds = abs((second_timestamp - first_timestamp).total_seconds())
    if elapsed_seconds == 0:
        return math.inf

    latitude_1 = math.radians(float(first["data"]["lat"]))
    latitude_2 = math.radians(float(second["data"]["lat"]))
    latitude_delta = latitude_2 - latitude_1
    longitude_delta = math.radians(
        float(second["data"]["lon"]) - float(first["data"]["lon"])
    )
    haversine = (
        math.sin(latitude_delta / 2) ** 2
        + math.cos(latitude_1)
        * math.cos(latitude_2)
        * math.sin(longitude_delta / 2) ** 2
    )
    distance_meters = 6_371_000 * 2 * math.atan2(
        math.sqrt(haversine),
        math.sqrt(1 - haversine),
    )
    return distance_meters / elapsed_seconds * 3.6


def classify_event_order(
    event_timestamp: datetime | str,
    high_watermark: datetime | str | None,
    *,
    watermark_seconds: int = OUT_OF_ORDER_WATERMARK_SECONDS,
) -> str:
    if high_watermark is None:
        return "on_time"
    event_time = _parse_timestamp(event_timestamp)
    high_water = _parse_timestamp(high_watermark)
    age_seconds = (high_water - event_time).total_seconds()
    if age_seconds <= 0:
        return "on_time"
    if age_seconds <= watermark_seconds:
        return "out_of_order"
    return "too_late"


def classify_telemetry(
    message: dict[str, Any],
    *,
    high_watermark: datetime | str | None,
    previous_valid_message: dict[str, Any] | None,
    duplicate: bool = False,
) -> dict[str, Any]:
    if duplicate:
        return {
            "accepted": False,
            "handling": "duplicate",
            "detections": ("duplicate",),
        }

    event_order = classify_event_order(message["timestamp"], high_watermark)
    detections = ("out_of_order",) if event_order != "on_time" else ()
    if event_order == "too_late":
        return {
            "accepted": False,
            "handling": "too_late",
            "detections": detections,
        }

    if (
        previous_valid_message is not None
        and implied_speed_kmh(previous_valid_message, message)
        > GPS_JUMP_SPEED_LIMIT_KMH
    ):
        return {
            "accepted": False,
            "handling": "gps_jump",
            "detections": (*detections, "gps_jump"),
        }

    return {"accepted": True, "handling": None, "detections": detections}


def evaluate_quality(
    manifest: Iterable[dict[str, Any]],
    detections: Iterable[dict[str, Any]],
    *,
    quality_dates: Iterable[str] = (),
) -> list[dict[str, Any]]:
    injected_ids: dict[tuple[str, str], set[str]] = defaultdict(set)
    detected_ids: dict[tuple[str, str], set[str]] = defaultdict(set)

    for entry in manifest:
        event_date = _parse_timestamp(
            entry.get("event_timestamp") or entry["injected_at"]
        ).date().isoformat()
        key = (event_date, entry["anomaly_type"])
        injected_ids[key].add(entry["message_id"])

    for detection in detections:
        event_date = _parse_timestamp(
            detection.get("event_timestamp")
            or detection.get("detected_at")
            or detection["timestamp"]
        ).date().isoformat()
        key = (event_date, detection["anomaly_type"])
        detected_ids[key].add(detection["message_id"])

    summaries = []
    keys = set(injected_ids) | set(detected_ids)
    keys.update(
        (quality_date, anomaly_type)
        for quality_date in quality_dates
        for anomaly_type in ANOMALY_TYPES
    )
    for event_date, anomaly_type in sorted(keys):
        key = (event_date, anomaly_type)
        injected = injected_ids[key]
        detected = detected_ids[key]
        caught = injected & detected
        summaries.append(
            {
                "quality_date": event_date,
                "anomaly_type": anomaly_type,
                "injected_count": len(injected),
                "caught_count": len(caught),
                "missed_count": len(injected - caught),
                "false_positive_count": len(detected - injected),
            }
        )
    return summaries
