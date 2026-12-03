from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Iterable


def create_sample_message(
    vehicle_id: str,
    route_id: str,
    sampled_at: datetime | None = None,
    *,
    direction_id: str = "OUT",
    latitude: float = -6.9147,
    longitude: float = 107.6098,
    speed_kmh: float = 20.4,
    heading: float = 0.0,
    occupancy: int = 18,
    trip_id: str | None = None,
    service_status: str | None = None,
) -> dict[str, Any]:
    if sampled_at is None:
        sampled_at = datetime.now(timezone.utc)
    if sampled_at.tzinfo is None:
        raise ValueError("sampled_at must include a timezone")
    if not 0 <= speed_kmh <= 60:
        raise ValueError("speed_kmh must be between 0 and 60")
    if not 0 <= heading < 360:
        raise ValueError("heading must be between 0 and 360")
    if not 0 <= occupancy <= 80:
        raise ValueError("occupancy must be between 0 and 80")

    timestamp = sampled_at.astimezone(timezone.utc).isoformat(timespec="seconds")
    timestamp = timestamp.replace("+00:00", "Z")
    vehicle_suffix = vehicle_id[4:] if vehicle_id.startswith("BUS-") else vehicle_id
    device_id = f"TEL-{vehicle_suffix}"
    if trip_id is None:
        trip_id = f"{route_id}-{direction_id}-{vehicle_id}-SAMPLE"

    message = {
        "message_id": f"{device_id}:{timestamp}",
        "device_id": device_id,
        "device_type": "bus_telematics",
        "vehicle_id": vehicle_id,
        "route_id": route_id,
        "direction_id": direction_id,
        "trip_id": trip_id,
        "timestamp": timestamp,
        "data": {
            "lat": latitude,
            "lon": longitude,
            "speed_kmh": float(speed_kmh),
            "heading": float(heading),
            "passengers_in": 0,
            "passengers_out": 0,
            "occupancy": occupancy,
        },
    }
    if service_status is not None:
        message["service_status"] = service_status
    return message


def aggregate_vehicle_window(
    vehicle_states: Iterable[dict[str, Any]],
) -> dict[str, int | float | None]:
    weighted_speed = 0.0
    sample_count = 0
    moving_bus_count = 0
    stopped_bus_count = 0

    for state in vehicle_states:
        count = int(state["sample_count"])
        if count <= 0:
            continue
        weighted_speed += float(state["average_speed_kmh"]) * count
        sample_count += count
        if float(state["latest_speed_kmh"]) > 0:
            moving_bus_count += 1
        else:
            stopped_bus_count += 1

    average_speed = (
        round(weighted_speed / sample_count, 6) if sample_count else None
    )
    return {
        "average_speed_kmh": average_speed,
        "sample_count": sample_count,
        "moving_bus_count": moving_bus_count,
        "stopped_bus_count": stopped_bus_count,
    }
