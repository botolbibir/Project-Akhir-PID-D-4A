from __future__ import annotations

import json
import logging
import math
import os
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)
DEFAULT_GEOJSON_PATH = Path(__file__).parent.parent / "data" / "bandung_osm_routes.geojson"
VEHICLES_PER_ROUTE = {"R01": 9, "R02": 8, "R03": 8}
ROUTE_SPEED_FACTORS = {"R01": 0.85, "R02": 0.95, "R03": 1.0}
STOP_COUNT_PER_DIRECTION = 8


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


def _point_at_distance(
    coordinates: list[list[float]],
    cumulative_distances: list[float],
    distance: float,
) -> list[float]:
    if distance <= 0:
        return list(coordinates[0])
    if distance >= cumulative_distances[-1]:
        return list(coordinates[-1])

    for index in range(1, len(coordinates)):
        if cumulative_distances[index] >= distance:
            segment_start = cumulative_distances[index - 1]
            segment_length = cumulative_distances[index] - segment_start
            fraction = (distance - segment_start) / segment_length
            first = coordinates[index - 1]
            second = coordinates[index]
            return [
                first[0] + (second[0] - first[0]) * fraction,
                first[1] + (second[1] - first[1]) * fraction,
            ]
    return list(coordinates[-1])


def _route_stops(route_id: str, direction_id: str, geometry: list[list[float]]) -> list[dict[str, Any]]:
    cumulative_distances = [0.0]
    for first, second in zip(geometry, geometry[1:]):
        cumulative_distances.append(
            cumulative_distances[-1] + _distance_meters(first, second)
        )
    route_length = cumulative_distances[-1]

    stops = []
    for sequence in range(STOP_COUNT_PER_DIRECTION):
        distance = route_length * sequence / (STOP_COUNT_PER_DIRECTION - 1)
        longitude, latitude = _point_at_distance(
            geometry,
            cumulative_distances,
            distance,
        )
        stops.append(
            {
                "stop_id": f"{route_id}-{direction_id}-S{sequence + 1:02d}",
                "route_id": route_id,
                "direction_id": direction_id,
                "stop_sequence": sequence + 1,
                "name": f"Halte simulasi {route_id}-{direction_id}-{sequence + 1:02d}",
                "coordinates": [longitude, latitude],
                "distance_m": round(distance, 1),
                "is_terminal": sequence in (0, STOP_COUNT_PER_DIRECTION - 1),
            }
        )
    return stops


def load_master_data(
    geojson_path: str | Path = DEFAULT_GEOJSON_PATH,
) -> dict[str, Any]:
    with Path(geojson_path).open(encoding="utf-8") as source_file:
        collection = json.load(source_file)

    features_by_route = {
        feature["properties"]["route_id"]: feature
        for feature in collection.get("features", [])
    }
    if set(features_by_route) != set(VEHICLES_PER_ROUTE):
        raise ValueError("OSM corridor snapshot must define routes R01, R02, and R03")

    routes = []
    for route_id in sorted(features_by_route):
        feature = features_by_route[route_id]
        if feature["geometry"]["type"] != "LineString":
            raise ValueError(f"{route_id} must have a LineString road geometry")
        outbound_geometry = [
            [float(longitude), float(latitude)]
            for longitude, latitude in feature["geometry"]["coordinates"]
        ]
        if len(outbound_geometry) < 2:
            raise ValueError(f"{route_id} must have at least two road coordinates")

        directions = []
        for direction_id, geometry in (
            ("OUT", outbound_geometry),
            ("IN", list(reversed(outbound_geometry))),
        ):
            stops = _route_stops(route_id, direction_id, geometry)
            directions.append(
                {
                    "direction_id": direction_id,
                    "geometry": geometry,
                    "stops": stops,
                    "start_stop_id": stops[0]["stop_id"],
                    "end_stop_id": stops[-1]["stop_id"],
                }
            )

        routes.append(
            {
                "route_id": route_id,
                "name": feature["properties"]["name"],
                "geometry": outbound_geometry,
                "length_m": float(feature["properties"]["length_m"]),
                "speed_factor": ROUTE_SPEED_FACTORS[route_id],
                "directions": directions,
            }
        )

    vehicles = []
    next_vehicle_number = 1
    for route_id, vehicle_count in VEHICLES_PER_ROUTE.items():
        direction_ranks = {"OUT": 0, "IN": 0}
        for route_vehicle_index in range(vehicle_count):
            direction_id = "OUT" if route_vehicle_index % 2 == 0 else "IN"
            direction_rank = direction_ranks[direction_id]
            direction_ranks[direction_id] += 1
            vehicles.append(
                {
                    "vehicle_id": f"BUS-{next_vehicle_number:03d}",
                    "device_id": f"TEL-{next_vehicle_number:03d}",
                    "route_id": route_id,
                    "initial_direction_id": direction_id,
                    "direction_rank": direction_rank,
                    "capacity": 80,
                }
            )
            next_vehicle_number += 1

    return {
        "snapshot_metadata": collection["metadata"],
        "routes": routes,
        "vehicles": vehicles,
        "schedules": [
            {
                "route_id": route["route_id"],
                "direction_id": direction["direction_id"],
                "service_start": "05:00:00",
                "service_end": "22:00:00",
                "headway_minutes": 15,
                "planned_speed_kmh": 20.0,
                "planned_dwell_seconds": 30,
                "terminal_layover_seconds": 300,
                "timezone": "Asia/Jakarta",
            }
            for route in routes
            for direction in route["directions"]
        ],
        "thresholds": [
            {"threshold_name": "max_speed_kmh", "threshold_value": 60.0, "unit": "km/h"},
            {"threshold_name": "vehicle_capacity", "threshold_value": 80, "unit": "passengers"},
            {"threshold_name": "stop_geofence_meters", "threshold_value": 50, "unit": "m"},
            {"threshold_name": "corridor_alert_meters", "threshold_value": 200, "unit": "m"},
            {"threshold_name": "corridor_recovery_meters", "threshold_value": 150, "unit": "m"},
        ],
    }


MASTER_SCHEMA = """
CREATE TABLE IF NOT EXISTS corridor (
    route_id VARCHAR(8) PRIMARY KEY,
    name VARCHAR(120) NOT NULL,
    geometry_geojson JSON NOT NULL,
    length_m DECIMAL(10, 1) NOT NULL,
    speed_factor DECIMAL(4, 2) NOT NULL
);
CREATE TABLE IF NOT EXISTS route_direction (
    route_id VARCHAR(8) NOT NULL,
    direction_id VARCHAR(8) NOT NULL,
    geometry_geojson JSON NOT NULL,
    start_stop_id VARCHAR(32) NOT NULL,
    end_stop_id VARCHAR(32) NOT NULL,
    PRIMARY KEY (route_id, direction_id),
    FOREIGN KEY (route_id) REFERENCES corridor(route_id)
);
CREATE TABLE IF NOT EXISTS stop (
    stop_id VARCHAR(32) PRIMARY KEY,
    route_id VARCHAR(8) NOT NULL,
    direction_id VARCHAR(8) NOT NULL,
    stop_sequence TINYINT UNSIGNED NOT NULL,
    name VARCHAR(120) NOT NULL,
    latitude DECIMAL(10, 7) NOT NULL,
    longitude DECIMAL(10, 7) NOT NULL,
    distance_m DECIMAL(10, 1) NOT NULL,
    is_terminal BOOLEAN NOT NULL,
    UNIQUE KEY uq_stop_order (route_id, direction_id, stop_sequence),
    FOREIGN KEY (route_id, direction_id) REFERENCES route_direction(route_id, direction_id)
);
CREATE TABLE IF NOT EXISTS vehicle (
    vehicle_id VARCHAR(16) PRIMARY KEY,
    device_id VARCHAR(16) NOT NULL UNIQUE,
    route_id VARCHAR(8) NOT NULL,
    initial_direction_id VARCHAR(8) NOT NULL,
    direction_rank TINYINT UNSIGNED NOT NULL,
    capacity TINYINT UNSIGNED NOT NULL,
    FOREIGN KEY (route_id) REFERENCES corridor(route_id)
);
CREATE TABLE IF NOT EXISTS service_schedule (
    route_id VARCHAR(8) NOT NULL,
    direction_id VARCHAR(8) NOT NULL,
    service_start TIME NOT NULL,
    service_end TIME NOT NULL,
    headway_minutes SMALLINT UNSIGNED NOT NULL,
    planned_speed_kmh DECIMAL(5, 2) NOT NULL,
    planned_dwell_seconds SMALLINT UNSIGNED NOT NULL,
    terminal_layover_seconds SMALLINT UNSIGNED NOT NULL,
    timezone VARCHAR(64) NOT NULL,
    PRIMARY KEY (route_id, direction_id),
    FOREIGN KEY (route_id, direction_id) REFERENCES route_direction(route_id, direction_id)
);
CREATE TABLE IF NOT EXISTS rule_threshold (
    threshold_name VARCHAR(64) PRIMARY KEY,
    threshold_value DECIMAL(12, 3) NOT NULL,
    unit VARCHAR(32) NOT NULL
);
"""


def _json(value: Any) -> str:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def seed_master_data(connection: Any, master_data: dict[str, Any]) -> None:
    with connection.cursor() as cursor:
        for statement in MASTER_SCHEMA.split(";"):
            if statement.strip():
                cursor.execute(statement)

        for route in master_data["routes"]:
            cursor.execute(
                """
                INSERT INTO corridor (route_id, name, geometry_geojson, length_m, speed_factor)
                VALUES (%s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE name=VALUES(name),
                    geometry_geojson=VALUES(geometry_geojson),
                    length_m=VALUES(length_m), speed_factor=VALUES(speed_factor)
                """,
                (
                    route["route_id"],
                    route["name"],
                    _json({"type": "LineString", "coordinates": route["geometry"]}),
                    route["length_m"],
                    route["speed_factor"],
                ),
            )
            for direction in route["directions"]:
                cursor.execute(
                    """
                    INSERT INTO route_direction
                        (route_id, direction_id, geometry_geojson, start_stop_id, end_stop_id)
                    VALUES (%s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE geometry_geojson=VALUES(geometry_geojson),
                        start_stop_id=VALUES(start_stop_id), end_stop_id=VALUES(end_stop_id)
                    """,
                    (
                        route["route_id"],
                        direction["direction_id"],
                        _json({"type": "LineString", "coordinates": direction["geometry"]}),
                        direction["start_stop_id"],
                        direction["end_stop_id"],
                    ),
                )
                for stop in direction["stops"]:
                    longitude, latitude = stop["coordinates"]
                    cursor.execute(
                        """
                        INSERT INTO stop
                            (stop_id, route_id, direction_id, stop_sequence, name,
                             latitude, longitude, distance_m, is_terminal)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON DUPLICATE KEY UPDATE name=VALUES(name),
                            latitude=VALUES(latitude), longitude=VALUES(longitude),
                            distance_m=VALUES(distance_m), is_terminal=VALUES(is_terminal)
                        """,
                        (
                            stop["stop_id"],
                            route["route_id"],
                            direction["direction_id"],
                            stop["stop_sequence"],
                            stop["name"],
                            latitude,
                            longitude,
                            stop["distance_m"],
                            stop["is_terminal"],
                        ),
                    )

        for vehicle in master_data["vehicles"]:
            cursor.execute(
                """
                INSERT INTO vehicle
                    (vehicle_id, device_id, route_id, initial_direction_id, direction_rank, capacity)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE device_id=VALUES(device_id),
                    route_id=VALUES(route_id), initial_direction_id=VALUES(initial_direction_id),
                    direction_rank=VALUES(direction_rank), capacity=VALUES(capacity)
                """,
                (
                    vehicle["vehicle_id"],
                    vehicle["device_id"],
                    vehicle["route_id"],
                    vehicle["initial_direction_id"],
                    vehicle["direction_rank"],
                    vehicle["capacity"],
                ),
            )

        for schedule in master_data["schedules"]:
            cursor.execute(
                """
                INSERT INTO service_schedule
                    (route_id, direction_id, service_start, service_end, headway_minutes,
                     planned_speed_kmh, planned_dwell_seconds, terminal_layover_seconds, timezone)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON DUPLICATE KEY UPDATE service_start=VALUES(service_start),
                    service_end=VALUES(service_end), headway_minutes=VALUES(headway_minutes),
                    planned_speed_kmh=VALUES(planned_speed_kmh),
                    planned_dwell_seconds=VALUES(planned_dwell_seconds),
                    terminal_layover_seconds=VALUES(terminal_layover_seconds),
                    timezone=VALUES(timezone)
                """,
                (
                    schedule["route_id"],
                    schedule["direction_id"],
                    schedule["service_start"],
                    schedule["service_end"],
                    schedule["headway_minutes"],
                    schedule["planned_speed_kmh"],
                    schedule["planned_dwell_seconds"],
                    schedule["terminal_layover_seconds"],
                    schedule["timezone"],
                ),
            )

        for threshold in master_data["thresholds"]:
            cursor.execute(
                """
                INSERT INTO rule_threshold (threshold_name, threshold_value, unit)
                VALUES (%s, %s, %s)
                ON DUPLICATE KEY UPDATE threshold_value=VALUES(threshold_value), unit=VALUES(unit)
                """,
                (
                    threshold["threshold_name"],
                    threshold["threshold_value"],
                    threshold["unit"],
                ),
            )
    connection.commit()
    logger.info(
        "seeded %d corridors, %d stops, and %d vehicles",
        len(master_data["routes"]),
        sum(len(direction["stops"]) for route in master_data["routes"] for direction in route["directions"]),
        len(master_data["vehicles"]),
    )


def _format_service_time(value: Any) -> str:
    if hasattr(value, "strftime"):
        return value.strftime("%H:%M:%S")
    if hasattr(value, "total_seconds"):
        total = int(value.total_seconds())
        hours, remainder = divmod(total, 3600)
        minutes, seconds = divmod(remainder, 60)
        return f"{hours:02d}:{minutes:02d}:{seconds:02d}"
    return str(value)


def load_master_data_from_database(connection: Any) -> dict[str, Any]:
    import pymysql

    def decode_json(value: Any) -> Any:
        if isinstance(value, bytes):
            value = value.decode("utf-8")
        return json.loads(value) if isinstance(value, str) else value

    with connection.cursor(pymysql.cursors.DictCursor) as cursor:
        cursor.execute(
            "SELECT route_id, name, geometry_geojson, length_m, speed_factor FROM corridor ORDER BY route_id"
        )
        corridor_rows = cursor.fetchall()
        routes = []
        for corridor in corridor_rows:
            cursor.execute(
                """
                SELECT direction_id, geometry_geojson, start_stop_id, end_stop_id
                FROM route_direction WHERE route_id=%s ORDER BY direction_id
                """,
                (corridor["route_id"],),
            )
            directions = []
            for direction_row in cursor.fetchall():
                cursor.execute(
                    """
                    SELECT stop_id, route_id, direction_id, stop_sequence, name,
                           longitude, latitude, distance_m, is_terminal
                    FROM stop WHERE route_id=%s AND direction_id=%s
                    ORDER BY stop_sequence
                    """,
                    (corridor["route_id"], direction_row["direction_id"]),
                )
                stops = [
                    {
                        "stop_id": row["stop_id"],
                        "route_id": row["route_id"],
                        "direction_id": row["direction_id"],
                        "stop_sequence": row["stop_sequence"],
                        "name": row["name"],
                        "coordinates": [float(row["longitude"]), float(row["latitude"])],
                        "distance_m": float(row["distance_m"]),
                        "is_terminal": bool(row["is_terminal"]),
                    }
                    for row in cursor.fetchall()
                ]
                geometry_document = decode_json(direction_row["geometry_geojson"])
                directions.append(
                    {
                        "direction_id": direction_row["direction_id"],
                        "geometry": geometry_document["coordinates"],
                        "stops": stops,
                        "start_stop_id": direction_row["start_stop_id"],
                        "end_stop_id": direction_row["end_stop_id"],
                    }
                )

            geometry_document = decode_json(corridor["geometry_geojson"])
            routes.append(
                {
                    "route_id": corridor["route_id"],
                    "name": corridor["name"],
                    "geometry": geometry_document["coordinates"],
                    "length_m": float(corridor["length_m"]),
                    "speed_factor": float(corridor["speed_factor"]),
                    "directions": directions,
                }
            )

        cursor.execute(
            """
            SELECT vehicle_id, device_id, route_id, initial_direction_id,
                   direction_rank, capacity
            FROM vehicle ORDER BY vehicle_id
            """
        )
        vehicles = [
            {
                **row,
                "direction_rank": int(row["direction_rank"]),
                "capacity": int(row["capacity"]),
            }
            for row in cursor.fetchall()
        ]
        cursor.execute(
            """
            SELECT route_id, direction_id, service_start, service_end, headway_minutes,
                   planned_speed_kmh, planned_dwell_seconds, terminal_layover_seconds, timezone
            FROM service_schedule ORDER BY route_id, direction_id
            """
        )
        schedules = [
            {
                **row,
                "service_start": _format_service_time(row["service_start"]),
                "service_end": _format_service_time(row["service_end"]),
                "headway_minutes": int(row["headway_minutes"]),
                "planned_speed_kmh": float(row["planned_speed_kmh"]),
                "planned_dwell_seconds": int(row["planned_dwell_seconds"]),
                "terminal_layover_seconds": int(row["terminal_layover_seconds"]),
            }
            for row in cursor.fetchall()
        ]
        cursor.execute(
            "SELECT threshold_name, threshold_value, unit FROM rule_threshold ORDER BY threshold_name"
        )
        thresholds = [
            {
                "threshold_name": row["threshold_name"],
                "threshold_value": float(row["threshold_value"]),
                "unit": row["unit"],
            }
            for row in cursor.fetchall()
        ]

    return {
        "snapshot_metadata": load_master_data()["snapshot_metadata"],
        "routes": routes,
        "vehicles": vehicles,
        "schedules": schedules,
        "thresholds": thresholds,
    }


def connect_and_seed() -> None:
    import pymysql

    connection = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "mysql"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.environ["MYSQL_ROOT_PASSWORD"],
        database=os.getenv("MYSQL_MASTER_DATABASE", "fleet_master"),
        charset="utf8mb4",
        autocommit=False,
    )
    try:
        seed_master_data(connection, load_master_data())
    finally:
        connection.close()


if __name__ == "__main__":
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    connect_and_seed()
