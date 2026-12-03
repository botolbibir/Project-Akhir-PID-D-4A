from __future__ import annotations

import json
import logging
import math
import re
from datetime import date, datetime, time, timedelta, timezone
from typing import Any

import pymysql
from pymongo import MongoClient, ReplaceOne, UpdateOne
from pymongo.errors import DuplicateKeyError

from app.data_quality import (
    classify_telemetry,
    evaluate_quality,
)
from app.signatures import process_signature_batch
from app.telemetry import aggregate_vehicle_window


logger = logging.getLogger(__name__)
_INDEXES_READY = False


def ensure_quality_schema(mysql_config: dict[str, Any]) -> None:
    database_name = mysql_config["database"]
    if not re.fullmatch(r"[A-Za-z0-9_]+", database_name):
        raise ValueError("MYSQL_QUALITY_DATABASE must contain only letters, digits, and underscores")
    connection_config = {
        key: value
        for key, value in mysql_config.items()
        if key != "database"
    }
    connection = pymysql.connect(**connection_config)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                f"CREATE DATABASE IF NOT EXISTS `{database_name}` "
                "CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci"
            )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{database_name}`.fact_data_quality_daily (
                  quality_date DATE NOT NULL,
                  anomaly_type VARCHAR(24) NOT NULL,
                  injected_count INT UNSIGNED NOT NULL,
                  caught_count INT UNSIGNED NOT NULL,
                  missed_count INT UNSIGNED NOT NULL,
                  false_positive_count INT UNSIGNED NOT NULL,
                  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                    ON UPDATE CURRENT_TIMESTAMP,
                  PRIMARY KEY (quality_date, anomaly_type)
                ) ENGINE=InnoDB
                """
            )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{database_name}`.fact_historical_data_quality_daily (
                  quality_date DATE NOT NULL,
                  anomaly_type VARCHAR(24) NOT NULL,
                  injected_count INT UNSIGNED NOT NULL,
                  caught_count INT UNSIGNED NOT NULL,
                  missed_count INT UNSIGNED NOT NULL,
                  false_positive_count INT UNSIGNED NOT NULL,
                  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                    ON UPDATE CURRENT_TIMESTAMP,
                  PRIMARY KEY (quality_date, anomaly_type)
                ) ENGINE=InnoDB
                """
            )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{database_name}`.fact_occupancy_15m (
                  route_id VARCHAR(8) NOT NULL,
                  direction_id VARCHAR(8) NOT NULL,
                  window_start DATETIME NOT NULL,
                  average_occupancy DECIMAL(6, 2) NOT NULL,
                  maximum_occupancy TINYINT UNSIGNED NOT NULL,
                  sample_count INT UNSIGNED NOT NULL,
                  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                    ON UPDATE CURRENT_TIMESTAMP,
                  PRIMARY KEY (route_id, direction_id, window_start),
                  KEY idx_occupancy_window (window_start, route_id, direction_id)
                ) ENGINE=InnoDB
                """
            )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{database_name}`.fact_route_kpi_7d (
                  as_of DATETIME(6) NOT NULL,
                  route_id VARCHAR(8) NOT NULL,
                  direction_id VARCHAR(8) NOT NULL,
                  window_start DATETIME(6) NOT NULL,
                  window_end DATETIME(6) NOT NULL,
                  scheduled_visits INT UNSIGNED NOT NULL,
                  on_time_visits INT UNSIGNED NOT NULL,
                  late_visits INT UNSIGNED NOT NULL,
                  missed_visits INT UNSIGNED NOT NULL,
                  on_time_rate DECIMAL(8, 6) NOT NULL,
                  average_delay_seconds DECIMAL(10, 2) NOT NULL,
                  best_rank SMALLINT UNSIGNED NOT NULL,
                  worst_rank SMALLINT UNSIGNED NOT NULL,
                  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                    ON UPDATE CURRENT_TIMESTAMP,
                  PRIMARY KEY (as_of, route_id, direction_id),
                  KEY idx_route_kpi_best (as_of, best_rank),
                  KEY idx_route_kpi_worst (as_of, worst_rank)
                ) ENGINE=InnoDB
                """
            )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{database_name}`.fact_stop_visit (
                  visit_id VARCHAR(128) NOT NULL PRIMARY KEY,
                  vehicle_id VARCHAR(16) NOT NULL,
                  route_id VARCHAR(8) NOT NULL,
                  direction_id VARCHAR(8) NOT NULL,
                  trip_id VARCHAR(64) NOT NULL,
                  stop_id VARCHAR(32) NOT NULL,
                  scheduled_arrival_at DATETIME(6) NOT NULL,
                  arrival_at DATETIME(6) NULL,
                  departure_at DATETIME(6) NULL,
                  status VARCHAR(16) NOT NULL,
                  lateness_seconds INT UNSIGNED NULL,
                  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                    ON UPDATE CURRENT_TIMESTAMP,
                  KEY idx_stop_visit_time (scheduled_arrival_at, route_id, direction_id),
                  KEY idx_stop_visit_vehicle (vehicle_id, scheduled_arrival_at)
                ) ENGINE=InnoDB
                """
            )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{database_name}`.fact_signature_alert (
                  alert_id VARCHAR(255) NOT NULL PRIMARY KEY,
                  alert_type VARCHAR(32) NOT NULL,
                  vehicle_id VARCHAR(16) NOT NULL,
                  route_id VARCHAR(8) NOT NULL,
                  direction_id VARCHAR(8) NOT NULL,
                  trip_id VARCHAR(64) NOT NULL,
                  visit_id VARCHAR(128) NULL,
                  status VARCHAR(16) NOT NULL,
                  started_at DATETIME(6) NOT NULL,
                  resolved_at DATETIME(6) NULL,
                  details JSON NOT NULL,
                  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                    ON UPDATE CURRENT_TIMESTAMP,
                  KEY idx_signature_alert_status (status, alert_type, started_at),
                  KEY idx_signature_alert_vehicle (vehicle_id, started_at)
                ) ENGINE=InnoDB
                """
            )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{database_name}`.signature_vehicle_state (
                  vehicle_id VARCHAR(16) NOT NULL PRIMARY KEY,
                  state_json JSON NOT NULL,
                  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                    ON UPDATE CURRENT_TIMESTAMP
                ) ENGINE=InnoDB
                """
            )
            for state_table in (
                "historical_signature_vehicle_state",
            ):
                cursor.execute(
                    f"""
                    CREATE TABLE IF NOT EXISTS `{database_name}`.`{state_table}` (
                      vehicle_id VARCHAR(16) NOT NULL PRIMARY KEY,
                      state_json JSON NOT NULL,
                      updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
                        ON UPDATE CURRENT_TIMESTAMP
                    ) ENGINE=InnoDB
                    """
                )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{database_name}`.dim_vehicle (
                  vehicle_id VARCHAR(16) NOT NULL PRIMARY KEY,
                  device_id VARCHAR(16) NOT NULL,
                  route_id VARCHAR(8) NOT NULL,
                  initial_direction_id VARCHAR(8) NOT NULL,
                  capacity TINYINT UNSIGNED NOT NULL
                ) ENGINE=InnoDB
                """
            )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{database_name}`.dim_route_direction (
                  route_id VARCHAR(8) NOT NULL,
                  direction_id VARCHAR(8) NOT NULL,
                  route_name VARCHAR(120) NOT NULL,
                  direction_name VARCHAR(32) NOT NULL,
                  geometry_geojson JSON NOT NULL,
                  PRIMARY KEY (route_id, direction_id)
                ) ENGINE=InnoDB
                """
            )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{database_name}`.dim_stop (
                  stop_id VARCHAR(32) NOT NULL PRIMARY KEY,
                  route_id VARCHAR(8) NOT NULL,
                  direction_id VARCHAR(8) NOT NULL,
                  stop_sequence TINYINT UNSIGNED NOT NULL,
                  stop_name VARCHAR(120) NOT NULL,
                  latitude DECIMAL(10, 7) NOT NULL,
                  longitude DECIMAL(10, 7) NOT NULL,
                  distance_m DECIMAL(10, 1) NOT NULL,
                  is_terminal BOOLEAN NOT NULL,
                  KEY idx_dim_stop_route (route_id, direction_id, stop_sequence)
                ) ENGINE=InnoDB
                """
            )
            cursor.execute(
                f"""
                CREATE TABLE IF NOT EXISTS `{database_name}`.dim_time (
                  date_key DATE NOT NULL PRIMARY KEY,
                  year SMALLINT UNSIGNED NOT NULL,
                  quarter TINYINT UNSIGNED NOT NULL,
                  month TINYINT UNSIGNED NOT NULL,
                  day_of_month TINYINT UNSIGNED NOT NULL,
                  day_of_week TINYINT UNSIGNED NOT NULL,
                  week_of_year TINYINT UNSIGNED NOT NULL,
                  day_name VARCHAR(12) NOT NULL
                ) ENGINE=InnoDB
                """
            )
            cursor.execute(
                f"""
                CREATE OR REPLACE VIEW `{database_name}`.fact_alert AS
                SELECT alert_id, alert_type, vehicle_id, route_id, direction_id,
                       trip_id, visit_id, status, started_at, resolved_at, details,
                       updated_at
                FROM `{database_name}`.fact_signature_alert
                """
            )
            cursor.execute(
                f"""
                CREATE OR REPLACE VIEW `{database_name}`.fact_stop_visit_star AS
                SELECT f.visit_id, f.vehicle_id, v.device_id, v.capacity,
                       f.route_id, r.route_name, f.direction_id, r.direction_name,
                       f.trip_id, f.stop_id, s.stop_name, s.stop_sequence,
                       t.date_key, f.scheduled_arrival_at, f.arrival_at,
                       f.departure_at, f.status, f.lateness_seconds
                FROM `{database_name}`.fact_stop_visit AS f
                LEFT JOIN `{database_name}`.dim_vehicle AS v
                  ON v.vehicle_id = f.vehicle_id
                LEFT JOIN `{database_name}`.dim_route_direction AS r
                  ON r.route_id = f.route_id AND r.direction_id = f.direction_id
                LEFT JOIN `{database_name}`.dim_stop AS s
                  ON s.stop_id = f.stop_id
                LEFT JOIN `{database_name}`.dim_time AS t
                  ON t.date_key = DATE(f.scheduled_arrival_at)
                """
            )
            cursor.execute(
                f"""
                CREATE OR REPLACE VIEW `{database_name}`.fact_alert_star AS
                SELECT f.alert_id, f.alert_type, f.vehicle_id, v.device_id,
                       f.route_id, r.route_name, f.direction_id, r.direction_name,
                       f.trip_id, f.visit_id, f.status, f.started_at,
                       f.resolved_at, f.details, t.date_key
                FROM `{database_name}`.fact_alert AS f
                LEFT JOIN `{database_name}`.dim_vehicle AS v
                  ON v.vehicle_id = f.vehicle_id
                LEFT JOIN `{database_name}`.dim_route_direction AS r
                  ON r.route_id = f.route_id AND r.direction_id = f.direction_id
                LEFT JOIN `{database_name}`.dim_time AS t
                  ON t.date_key = DATE(f.started_at)
                """
            )
        connection.commit()
    except Exception:
        connection.rollback()
        logger.exception("Could not ensure the warehouse fact and state schemas")
        raise
    finally:
        connection.close()


def _mysql_datetime(value: datetime | str | None) -> datetime | None:
    if value is None:
        return None
    return parse_telemetry_timestamp(value).replace(tzinfo=None)


def seed_warehouse_dimensions(
    mysql_config: dict[str, Any],
    master_data: dict[str, Any],
    start_at: datetime,
    end_at: datetime,
) -> None:
    if end_at < start_at:
        raise ValueError("end_at must not be earlier than start_at")

    vehicles = [
        (
            vehicle["vehicle_id"],
            vehicle["device_id"],
            vehicle["route_id"],
            vehicle["initial_direction_id"],
            vehicle["capacity"],
        )
        for vehicle in master_data["vehicles"]
    ]
    route_directions = [
        (
            route["route_id"],
            direction["direction_id"],
            route["name"],
            "Pergi" if direction["direction_id"] == "OUT" else "Pulang",
            json.dumps(direction["geometry"], separators=(",", ":")),
        )
        for route in master_data["routes"]
        for direction in route["directions"]
    ]
    stops = [
        (
            stop["stop_id"],
            route["route_id"],
            direction["direction_id"],
            stop["stop_sequence"],
            stop["name"],
            stop["coordinates"][1],
            stop["coordinates"][0],
            stop["distance_m"],
            stop["is_terminal"],
        )
        for route in master_data["routes"]
        for direction in route["directions"]
        for stop in direction["stops"]
    ]
    first_date = start_at.astimezone(timezone.utc).date()
    last_date = end_at.astimezone(timezone.utc).date()
    time_dimensions = []
    current_date = first_date
    while current_date <= last_date:
        time_dimensions.append(
            (
                current_date,
                current_date.year,
                (current_date.month - 1) // 3 + 1,
                current_date.month,
                current_date.day,
                current_date.isoweekday(),
                current_date.isocalendar()[1],
                current_date.strftime("%A"),
            )
        )
        current_date += timedelta(days=1)

    connection = pymysql.connect(**mysql_config)
    try:
        with connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO dim_vehicle (
                    vehicle_id, device_id, route_id, initial_direction_id, capacity
                )
                VALUES (%s, %s, %s, %s, %s) AS incoming
                ON DUPLICATE KEY UPDATE
                    device_id = incoming.device_id,
                    route_id = incoming.route_id,
                    initial_direction_id = incoming.initial_direction_id,
                    capacity = incoming.capacity
                """,
                vehicles,
            )
            cursor.executemany(
                """
                INSERT INTO dim_route_direction (
                    route_id, direction_id, route_name, direction_name,
                    geometry_geojson
                )
                VALUES (%s, %s, %s, %s, %s) AS incoming
                ON DUPLICATE KEY UPDATE
                    route_name = incoming.route_name,
                    direction_name = incoming.direction_name,
                    geometry_geojson = incoming.geometry_geojson
                """,
                route_directions,
            )
            cursor.executemany(
                """
                INSERT INTO dim_stop (
                    stop_id, route_id, direction_id, stop_sequence, stop_name,
                    latitude, longitude, distance_m, is_terminal
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) AS incoming
                ON DUPLICATE KEY UPDATE
                    route_id = incoming.route_id,
                    direction_id = incoming.direction_id,
                    stop_sequence = incoming.stop_sequence,
                    stop_name = incoming.stop_name,
                    latitude = incoming.latitude,
                    longitude = incoming.longitude,
                    distance_m = incoming.distance_m,
                    is_terminal = incoming.is_terminal
                """,
                stops,
            )
            cursor.executemany(
                """
                INSERT INTO dim_time (
                    date_key, year, quarter, month, day_of_month, day_of_week,
                    week_of_year, day_name
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s) AS incoming
                ON DUPLICATE KEY UPDATE
                    year = incoming.year,
                    quarter = incoming.quarter,
                    month = incoming.month,
                    day_of_month = incoming.day_of_month,
                    day_of_week = incoming.day_of_week,
                    week_of_year = incoming.week_of_year,
                    day_name = incoming.day_name
                """,
                time_dimensions,
            )
        connection.commit()
    except Exception:
        connection.rollback()
        logger.exception("Could not seed warehouse dimensions")
        raise
    finally:
        connection.close()


def persist_signature_batch(
    documents: list[dict[str, Any]],
    master_data: dict[str, Any],
    mysql_config: dict[str, Any],
    *,
    state_table: str = "signature_vehicle_state",
) -> dict[str, Any]:
    if state_table not in {
        "signature_vehicle_state",
        "historical_signature_vehicle_state",
    }:
        raise ValueError("unsupported signature state table")
    vehicle_ids = sorted({document["vehicle_id"] for document in documents})
    if not vehicle_ids:
        return {"stop_visits": [], "alerts": [], "state_by_vehicle": {}}

    connection = pymysql.connect(**mysql_config)
    try:
        with connection.cursor() as cursor:
            placeholders = ", ".join(["%s"] * len(vehicle_ids))
            cursor.execute(
                f"SELECT vehicle_id, state_json FROM `{state_table}` "
                f"WHERE vehicle_id IN ({placeholders})",
                vehicle_ids,
            )
            previous_state = {}
            for vehicle_id, state_json in cursor.fetchall():
                previous_state[vehicle_id] = (
                    json.loads(state_json)
                    if isinstance(state_json, (str, bytes))
                    else state_json
                )

            result = process_signature_batch(documents, master_data, previous_state)
            cursor.executemany(
                """
                INSERT INTO fact_stop_visit (
                    visit_id, vehicle_id, route_id, direction_id, trip_id, stop_id,
                    scheduled_arrival_at, arrival_at, departure_at, status,
                    lateness_seconds
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) AS incoming
                ON DUPLICATE KEY UPDATE
                    scheduled_arrival_at = incoming.scheduled_arrival_at,
                    arrival_at = incoming.arrival_at,
                    departure_at = incoming.departure_at,
                    status = incoming.status,
                    lateness_seconds = incoming.lateness_seconds,
                    updated_at = CURRENT_TIMESTAMP
                """,
                [
                    (
                        visit["visit_id"],
                        visit["vehicle_id"],
                        visit["route_id"],
                        visit["direction_id"],
                        visit["trip_id"],
                        visit["stop_id"],
                        _mysql_datetime(visit["scheduled_arrival_at"]),
                        _mysql_datetime(visit["arrival_at"]),
                        _mysql_datetime(visit["departure_at"]),
                        visit["status"],
                        visit["lateness_seconds"],
                    )
                    for visit in result["stop_visits"]
                ],
            )
            cursor.executemany(
                """
                INSERT INTO fact_signature_alert (
                    alert_id, alert_type, vehicle_id, route_id, direction_id,
                    trip_id, visit_id, status, started_at, resolved_at, details
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) AS incoming
                ON DUPLICATE KEY UPDATE
                    status = incoming.status,
                    resolved_at = incoming.resolved_at,
                    details = incoming.details,
                    updated_at = CURRENT_TIMESTAMP
                """,
                [
                    (
                        alert["alert_id"],
                        alert["alert_type"],
                        alert["vehicle_id"],
                        alert["route_id"],
                        alert["direction_id"],
                        alert["trip_id"],
                        alert["visit_id"],
                        alert["status"],
                        _mysql_datetime(alert["started_at"]),
                        _mysql_datetime(alert["resolved_at"]),
                        json.dumps(alert["details"], separators=(",", ":")),
                    )
                    for alert in result["alerts"]
                ],
            )
            cursor.executemany(
                f"""
                INSERT INTO `{state_table}` (vehicle_id, state_json)
                VALUES (%s, %s) AS incoming
                ON DUPLICATE KEY UPDATE
                    state_json = incoming.state_json,
                    updated_at = CURRENT_TIMESTAMP
                """,
                [
                    (
                        vehicle_id,
                        json.dumps(state, default=_json_datetime, separators=(",", ":")),
                    )
                    for vehicle_id, state in result["state_by_vehicle"].items()
                ],
            )
        connection.commit()
        return result
    except Exception:
        connection.rollback()
        logger.exception("Could not persist stop-visit and signature-alert facts")
        raise
    finally:
        connection.close()


def _json_datetime(value: Any) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Object of type {type(value).__name__} is not JSON serializable")


def parse_telemetry_timestamp(value: str | datetime) -> datetime:
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        parsed = value
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def is_valid_telemetry_message(message: Any) -> bool:
    if not isinstance(message, dict):
        return False
    required = (
        "message_id",
        "device_id",
        "vehicle_id",
        "route_id",
        "direction_id",
        "timestamp",
        "data",
    )
    if any(not message.get(field) for field in required):
        return False
    data = message["data"]
    if not isinstance(data, dict):
        return False
    try:
        latitude = float(data["lat"])
        longitude = float(data["lon"])
        speed = float(data["speed_kmh"])
        heading = float(data["heading"])
        occupancy = int(data["occupancy"])
        parse_telemetry_timestamp(message["timestamp"])
    except (KeyError, TypeError, ValueError, OverflowError):
        return False
    return (
        math.isfinite(latitude)
        and -90 <= latitude <= 90
        and math.isfinite(longitude)
        and -180 <= longitude <= 180
        and math.isfinite(speed)
        and 0 <= speed <= 60
        and math.isfinite(heading)
        and 0 <= heading < 360
        and 0 <= occupancy <= 80
        and message.get("service_status") in {"in_service", "layover", "parked"}
    )


def _delivery_id(row: Any) -> str:
    return f"{row.topic}:{row.partition}:{row.offset}"


def _ensure_indexes(database: Any) -> None:
    global _INDEXES_READY
    if _INDEXES_READY:
        return
    database["clean_telemetry"].create_index(
        [("vehicle_id", 1), ("event_timestamp", 1)]
    )
    database["clean_telemetry"].create_index("event_timestamp")
    database["detected_quality_events"].create_index("event_timestamp")
    database["injection_manifest"].create_index("event_timestamp")
    database["vehicle_window_state"].create_index(
        [("window_start", 1), ("window_end", 1), ("window_minutes", 1)]
    )
    _INDEXES_READY = True


def _upsert_detection(
    collection: Any,
    *,
    message: dict[str, Any],
    anomaly_type: str,
    detected_at: datetime,
    details: str,
) -> None:
    collection.replace_one(
        {"_id": f"{anomaly_type}:{message['message_id']}"},
        {
            "_id": f"{anomaly_type}:{message['message_id']}",
            "message_id": message["message_id"],
            "vehicle_id": message["vehicle_id"],
            "anomaly_type": anomaly_type,
            "event_timestamp": parse_telemetry_timestamp(message["timestamp"]),
            "detected_at": detected_at,
            "details": details,
        },
        upsert=True,
    )


def clean_telemetry_document(
    message: dict[str, Any],
    delivery_id: str,
    received_at: datetime,
) -> dict[str, Any]:
    data = message["data"]
    return {
        "_id": message["message_id"],
        "message_id": message["message_id"],
        "first_delivery_id": delivery_id,
        "device_id": message["device_id"],
        "vehicle_id": message["vehicle_id"],
        "route_id": message["route_id"],
        "direction_id": message["direction_id"],
        "trip_id": message.get("trip_id"),
        "service_status": message["service_status"],
        "event_timestamp": parse_telemetry_timestamp(message["timestamp"]),
        "received_at": received_at,
        "latitude": float(data["lat"]),
        "longitude": float(data["lon"]),
        "speed_kmh": float(data["speed_kmh"]),
        "heading": float(data["heading"]),
        "occupancy": int(data["occupancy"]),
    }


def _store_current_positions(
    documents: list[dict[str, Any]],
    mysql_config: dict[str, Any],
) -> None:
    latest_by_vehicle: dict[str, dict[str, Any]] = {}
    for document in documents:
        previous = latest_by_vehicle.get(document["vehicle_id"])
        if (
            previous is None
            or document["event_timestamp"] >= previous["event_timestamp"]
        ):
            latest_by_vehicle[document["vehicle_id"]] = document
    if not latest_by_vehicle:
        return

    statement = """
        INSERT INTO current_bus_position (
            vehicle_id, device_id, route_id, direction_id, trip_id,
            event_timestamp, latitude, longitude, speed_kmh, heading,
            occupancy, service_status
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s) AS incoming
        ON DUPLICATE KEY UPDATE
            device_id = IF(incoming.event_timestamp >= current_bus_position.event_timestamp,
                           incoming.device_id, current_bus_position.device_id),
            route_id = IF(incoming.event_timestamp >= current_bus_position.event_timestamp,
                          incoming.route_id, current_bus_position.route_id),
            direction_id = IF(incoming.event_timestamp >= current_bus_position.event_timestamp,
                               incoming.direction_id, current_bus_position.direction_id),
            trip_id = IF(incoming.event_timestamp >= current_bus_position.event_timestamp,
                         incoming.trip_id, current_bus_position.trip_id),
            latitude = IF(incoming.event_timestamp >= current_bus_position.event_timestamp,
                          incoming.latitude, current_bus_position.latitude),
            longitude = IF(incoming.event_timestamp >= current_bus_position.event_timestamp,
                           incoming.longitude, current_bus_position.longitude),
            speed_kmh = IF(incoming.event_timestamp >= current_bus_position.event_timestamp,
                           incoming.speed_kmh, current_bus_position.speed_kmh),
            heading = IF(incoming.event_timestamp >= current_bus_position.event_timestamp,
                         incoming.heading, current_bus_position.heading),
            occupancy = IF(incoming.event_timestamp >= current_bus_position.event_timestamp,
                           incoming.occupancy, current_bus_position.occupancy),
            service_status = IF(incoming.event_timestamp >= current_bus_position.event_timestamp,
                                incoming.service_status, current_bus_position.service_status),
            updated_at = IF(incoming.event_timestamp >= current_bus_position.event_timestamp,
                            CURRENT_TIMESTAMP, current_bus_position.updated_at),
            event_timestamp = GREATEST(current_bus_position.event_timestamp,
                                       incoming.event_timestamp)
    """
    positions = [
        (
            document["vehicle_id"],
            document["device_id"],
            document["route_id"],
            document["direction_id"],
            document["trip_id"],
            document["event_timestamp"].replace(tzinfo=None),
            document["latitude"],
            document["longitude"],
            document["speed_kmh"],
            document["heading"],
            document["occupancy"],
            document["service_status"],
        )
        for document in latest_by_vehicle.values()
    ]
    connection = pymysql.connect(**mysql_config)
    try:
        with connection.cursor() as cursor:
            cursor.executemany(statement, positions)
        connection.commit()
    except Exception:
        connection.rollback()
        logger.exception("Could not update current positions from clean telemetry")
        raise
    finally:
        connection.close()


def _window_start(event_timestamp: datetime, duration_minutes: int) -> datetime:
    minute = event_timestamp.minute - event_timestamp.minute % duration_minutes
    return event_timestamp.replace(minute=minute, second=0, microsecond=0)


def _refresh_window_aggregates(
    database: Any,
    clean_documents: list[dict[str, Any]],
) -> None:
    affected_windows: set[tuple[str, datetime, datetime]] = set()
    for document in clean_documents:
        event_timestamp = document["event_timestamp"]
        for duration, minutes in (("1m", 1), ("15m", 15)):
            start = _window_start(event_timestamp, minutes)
            affected_windows.add(
                (duration, start, start + timedelta(minutes=minutes))
            )

    for duration, start, end in affected_windows:
        minutes = 1 if duration == "1m" else 15
        vehicle_states = database["vehicle_window_state"]
        aggregate_collection = database[f"telemetry_aggregates_{duration}"]
        states = database["clean_telemetry"].aggregate(
            [
                {"$match": {"event_timestamp": {"$gte": start, "$lt": end}}},
                {"$sort": {"vehicle_id": 1, "event_timestamp": 1}},
                {
                    "$group": {
                        "_id": "$vehicle_id",
                        "average_speed_kmh": {"$avg": "$speed_kmh"},
                        "sample_count": {"$sum": 1},
                        "latest_speed_kmh": {"$last": "$speed_kmh"},
                    }
                },
            ]
        )
        for state in states:
            vehicle_id = state["_id"]
            state_id = f"{duration}:{start.isoformat()}:{vehicle_id}"
            vehicle_state = {
                "_id": state_id,
                "window_start": start,
                "window_end": end,
                "window_minutes": minutes,
                "vehicle_id": vehicle_id,
                "average_speed_kmh": state["average_speed_kmh"],
                "sample_count": state["sample_count"],
                "latest_speed_kmh": state["latest_speed_kmh"],
            }
            vehicle_states.replace_one(
                {"_id": state_id},
                vehicle_state,
                upsert=True,
            )

        all_states = list(
            vehicle_states.find(
                {"window_start": start, "window_end": end, "window_minutes": minutes},
                {"_id": 0, "average_speed_kmh": 1, "sample_count": 1, "latest_speed_kmh": 1},
            )
        )
        aggregate_collection.replace_one(
            {"window_start": start, "window_end": end},
            {
                "window_start": start,
                "window_end": end,
                "window_minutes": minutes,
                "updated_at": datetime.now(timezone.utc),
                **aggregate_vehicle_window(all_states),
            },
            upsert=True,
        )


def _store_quality_summaries(
    database: Any,
    mysql_config: dict[str, Any],
    quality_dates: set[date],
) -> None:
    if not quality_dates:
        return
    summaries = []
    now = datetime.now(timezone.utc)
    evaluated_dates = []
    for quality_date in sorted(quality_dates):
        state_id = quality_date.isoformat()
        evaluation_state = database["quality_evaluation_state"].find_one(
            {"_id": state_id}
        )
        if (
            evaluation_state is not None
            and (
                now - parse_telemetry_timestamp(
                    evaluation_state["last_evaluated_at"]
                )
            ).total_seconds() < 60
        ):
            continue
        start = datetime.combine(quality_date, time.min, tzinfo=timezone.utc)
        end = start + timedelta(days=1)
        manifest = list(
            database["injection_manifest"].find(
                {"event_timestamp": {"$gte": start, "$lt": end}},
                {"_id": 0},
            )
        )
        detections = list(
            database["detected_quality_events"].find(
                {"event_timestamp": {"$gte": start, "$lt": end}},
                {"_id": 0},
            )
        )
        summaries.extend(
            evaluate_quality(
                manifest,
                detections,
                quality_dates=[quality_date.isoformat()],
            )
        )
        evaluated_dates.append(state_id)

    if not summaries:
        return
    statement = """
        INSERT INTO fact_data_quality_daily (
            quality_date, anomaly_type, injected_count, caught_count,
            missed_count, false_positive_count
        )
        VALUES (%s, %s, %s, %s, %s, %s) AS incoming
        ON DUPLICATE KEY UPDATE
            injected_count = incoming.injected_count,
            caught_count = incoming.caught_count,
            missed_count = incoming.missed_count,
            false_positive_count = incoming.false_positive_count,
            updated_at = CURRENT_TIMESTAMP
    """
    values = [
        (
            summary["quality_date"],
            summary["anomaly_type"],
            summary["injected_count"],
            summary["caught_count"],
            summary["missed_count"],
            summary["false_positive_count"],
        )
        for summary in summaries
    ]
    connection = pymysql.connect(**mysql_config)
    try:
        with connection.cursor() as cursor:
            cursor.executemany(statement, values)
        connection.commit()
    except Exception:
        connection.rollback()
        logger.exception("Could not update daily data-quality summaries")
        raise
    finally:
        connection.close()
    for state_id in evaluated_dates:
        database["quality_evaluation_state"].replace_one(
            {"_id": state_id},
            {"_id": state_id, "last_evaluated_at": now},
            upsert=True,
        )


def process_telemetry_batch(
    batch: Any,
    batch_id: int,
    *,
    mongo_uri: str,
    database_name: str,
    mysql_config: dict[str, Any],
    quality_mysql_config: dict[str, Any],
    master_data: dict[str, Any],
) -> None:
    rows = sorted(batch.select(
        "topic",
        "partition",
        "offset",
        batch["value"].cast("string").alias("raw_payload"),
    ).collect(), key=lambda row: (row.topic, row.partition, row.offset))
    if not rows:
        return

    received_at = datetime.now(timezone.utc)
    raw_operations = []
    parsed_rows = []
    for row in rows:
        delivery_id = _delivery_id(row)
        raw_payload = row.raw_payload
        try:
            message = json.loads(raw_payload)
        except (json.JSONDecodeError, TypeError):
            message = None
        raw_operations.append(
            UpdateOne(
                {"_id": delivery_id},
                {"$setOnInsert": {
                    "_id": delivery_id,
                    "raw_payload": raw_payload,
                    "message_id": message.get("message_id") if isinstance(message, dict) else None,
                    "received_at": received_at,
                    "kafka_topic": row.topic,
                    "kafka_partition": row.partition,
                    "kafka_offset": row.offset,
                    "kafka_batch_id": batch_id,
                }},
                upsert=True,
            )
        )
        parsed_rows.append((delivery_id, message, raw_payload))

    clean_documents: list[dict[str, Any]] = []
    quality_dates: set[date] = set()
    with MongoClient(mongo_uri) as client:
        database = client[database_name]
        _ensure_indexes(database)
        database["raw_telemetry"].bulk_write(raw_operations, ordered=False)
        completed_deliveries = []
        for delivery_id, message, raw_payload in parsed_rows:
            delivery_collection = database["processed_deliveries"]
            if delivery_collection.find_one({"_id": delivery_id}):
                continue
            detected_at = datetime.now(timezone.utc)
            if not is_valid_telemetry_message(message):
                completed_deliveries.append(
                    {"_id": delivery_id, "processed_at": detected_at, "valid": False}
                )
                continue

            event_timestamp = parse_telemetry_timestamp(message["timestamp"])
            quality_dates.add(event_timestamp.date())
            message_id = message["message_id"]
            seen = database["seen_message_ids"].find_one({"_id": message_id})
            clean_existing = (
                None
                if seen is not None
                else database["clean_telemetry"].find_one(
                    {"_id": message_id},
                    {"first_delivery_id": 1},
                )
            )
            if seen is not None:
                first_delivery_id = seen["first_delivery_id"]
            elif clean_existing is not None:
                first_delivery_id = clean_existing.get("first_delivery_id")
            else:
                first_delivery_id = None
            duplicate = first_delivery_id is not None and first_delivery_id != delivery_id

            state = database["quality_vehicle_state"].find_one(
                {"_id": message["vehicle_id"]}
            )
            high_watermark = state.get("max_event_timestamp") if state else None
            previous_document = None
            if not duplicate:
                previous_document = database["clean_telemetry"].find_one(
                    {
                        "vehicle_id": message["vehicle_id"],
                        "event_timestamp": {"$lt": event_timestamp},
                    },
                    sort=[("event_timestamp", -1)],
                )
            previous_message = (
                {
                    "timestamp": previous_document["event_timestamp"],
                    "data": {
                        "lat": previous_document["latitude"],
                        "lon": previous_document["longitude"],
                    },
                }
                if previous_document is not None
                else None
            )
            decision = classify_telemetry(
                message,
                high_watermark=high_watermark,
                previous_valid_message=previous_message,
                duplicate=duplicate,
            )
            for anomaly_type in decision["detections"]:
                _upsert_detection(
                    database["detected_quality_events"],
                    message=message,
                    anomaly_type=anomaly_type,
                    detected_at=detected_at,
                    details=decision["handling"] or anomaly_type,
                )
            if not decision["accepted"]:
                if not duplicate:
                    database["seen_message_ids"].update_one(
                        {"_id": message_id},
                        {"$setOnInsert": {"first_delivery_id": delivery_id}},
                        upsert=True,
                    )
                completed_deliveries.append(
                    {
                        "_id": delivery_id,
                        "processed_at": detected_at,
                        "valid": True,
                        "handling": decision["handling"],
                    }
                )
                continue

            document = clean_telemetry_document(message, delivery_id, received_at)
            try:
                database["clean_telemetry"].insert_one(document)
            except DuplicateKeyError:
                document = database["clean_telemetry"].find_one(
                    {"_id": message_id}
                )
            if document is not None:
                clean_documents.append(document)
                database["quality_vehicle_state"].update_one(
                    {"_id": message["vehicle_id"]},
                    {"$max": {"max_event_timestamp": event_timestamp}},
                    upsert=True,
                )
            completed_deliveries.append(
                {"_id": delivery_id, "processed_at": detected_at, "valid": True}
            )

        if clean_documents:
            _store_current_positions(clean_documents, mysql_config)
            _refresh_window_aggregates(database, clean_documents)
            persist_signature_batch(
                clean_documents,
                master_data,
                quality_mysql_config,
            )
        _store_quality_summaries(database, quality_mysql_config, quality_dates)
        if completed_deliveries:
            database["processed_deliveries"].bulk_write(
                [
                    ReplaceOne({"_id": entry["_id"]}, entry, upsert=True)
                    for entry in completed_deliveries
                ],
                ordered=False,
            )

    logger.info(
        "processed batch %s: %d raw deliveries, %d clean telemetry records",
        batch_id,
        len(rows),
        len(clean_documents),
    )
