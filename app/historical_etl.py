from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta, timezone
from itertools import islice
from typing import Any

import pandas as pd
import pymysql
from pymongo import MongoClient, ReplaceOne

from app.data_quality import classify_telemetry, evaluate_quality
from app.quality_pipeline import (
    clean_telemetry_document,
    ensure_quality_schema,
    is_valid_telemetry_message,
    parse_telemetry_timestamp,
    persist_signature_batch,
    seed_warehouse_dimensions,
)
from app.route_analytics import calculate_route_kpis


logger = logging.getLogger(__name__)
QUALITY_GRACE_PERIOD = timedelta(minutes=5)
OCCUPANCY_WINDOW_MINUTES = 15


def _utc_datetime(value: datetime | str) -> datetime:
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if value.tzinfo is None or value.utcoffset() is None:
        return datetime(
            value.year,
            value.month,
            value.day,
            value.hour,
            value.minute,
            value.second,
            value.microsecond,
            tzinfo=timezone.utc,
        )
    return datetime.fromtimestamp(value.timestamp(), tz=timezone.utc)


def _decode_message(payload: Any) -> Any:
    if not isinstance(payload, str):
        return None
    try:
        return json.loads(payload)
    except json.JSONDecodeError:
        logger.warning("Skipping malformed historical telemetry JSON")
        return None


def _write_quality_summaries(
    summaries: list[dict[str, Any]],
    mysql_config: dict[str, Any],
) -> None:
    if not summaries:
        return
    connection = pymysql.connect(**mysql_config)
    try:
        with connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO fact_historical_data_quality_daily (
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
                """,
                [
                    (
                        summary["quality_date"],
                        summary["anomaly_type"],
                        summary["injected_count"],
                        summary["caught_count"],
                        summary["missed_count"],
                        summary["false_positive_count"],
                    )
                    for summary in summaries
                ],
            )
        connection.commit()
    except Exception:
        connection.rollback()
        logger.exception("Could not persist historical data-quality summaries")
        raise
    finally:
        connection.close()


def _accumulate_occupancy(
    clean_documents: list[dict[str, Any]],
    aggregates: dict[tuple[str, str, datetime], dict[str, int]],
) -> None:
    if not clean_documents:
        return
    frame = pd.DataFrame(clean_documents)
    frame["event_timestamp"] = pd.to_datetime(
        frame["event_timestamp"], utc=True, errors="raise"
    )
    frame["window_start"] = (
        frame["event_timestamp"]
        .dt.floor(f"{OCCUPANCY_WINDOW_MINUTES}min")
        .dt.tz_localize(None)
    )
    grouped = frame.groupby(
        ["route_id", "direction_id", "window_start"],
        sort=False,
    )["occupancy"].agg(["sum", "count", "max"])
    for (route_id, direction_id, window_start), row in grouped.iterrows():
        key = (route_id, direction_id, window_start.to_pydatetime())
        aggregate = aggregates.setdefault(
            key,
            {"occupancy_sum": 0, "sample_count": 0, "maximum_occupancy": 0},
        )
        aggregate["occupancy_sum"] += int(row["sum"])
        aggregate["sample_count"] += int(row["count"])
        aggregate["maximum_occupancy"] = max(
            aggregate["maximum_occupancy"],
            int(row["max"]),
        )


def _write_occupancy_aggregates(
    aggregates: dict[tuple[str, str, datetime], dict[str, int]],
    mysql_config: dict[str, Any],
) -> None:
    if not aggregates:
        return
    connection = pymysql.connect(**mysql_config)
    try:
        with connection.cursor() as cursor:
            cursor.executemany(
                """
                INSERT INTO fact_occupancy_15m (
                    route_id, direction_id, window_start, average_occupancy,
                    maximum_occupancy, sample_count
                )
                VALUES (%s, %s, %s, %s, %s, %s) AS incoming
                ON DUPLICATE KEY UPDATE
                    average_occupancy = incoming.average_occupancy,
                    maximum_occupancy = incoming.maximum_occupancy,
                    sample_count = incoming.sample_count,
                    updated_at = CURRENT_TIMESTAMP
                """,
                [
                    (
                        route_id,
                        direction_id,
                        window_start,
                        round(values["occupancy_sum"] / values["sample_count"], 2),
                        values["maximum_occupancy"],
                        values["sample_count"],
                    )
                    for (route_id, direction_id, window_start), values
                    in aggregates.items()
                ],
            )
        connection.commit()
    except Exception:
        connection.rollback()
        logger.exception("Could not persist historical occupancy aggregates")
        raise
    finally:
        connection.close()


def _refresh_route_kpis(
    mysql_config: dict[str, Any],
    as_of: datetime,
) -> int:
    as_of_utc = _utc_datetime(as_of)
    window_start = as_of_utc - timedelta(days=7)
    window_end = as_of_utc - QUALITY_GRACE_PERIOD
    connection = pymysql.connect(**mysql_config)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT route_id, direction_id, scheduled_arrival_at, arrival_at,
                       status, lateness_seconds
                FROM fact_stop_visit
                WHERE scheduled_arrival_at >= %s
                  AND scheduled_arrival_at <= %s
                """,
                (window_start.replace(tzinfo=None), window_end.replace(tzinfo=None)),
            )
            visits = pd.DataFrame(
                cursor.fetchall(),
                columns=[column[0] for column in cursor.description],
            )
            kpis = calculate_route_kpis(visits, as_of=as_of_utc)
            cursor.execute(
                "DELETE FROM fact_route_kpi_7d WHERE as_of = %s",
                (as_of_utc.replace(tzinfo=None),),
            )
            if not kpis.empty:
                cursor.executemany(
                    """
                    INSERT INTO fact_route_kpi_7d (
                        as_of, route_id, direction_id, window_start, window_end,
                        scheduled_visits, on_time_visits, late_visits, missed_visits,
                        on_time_rate, average_delay_seconds, best_rank, worst_rank
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    [
                        (
                            as_of_utc.replace(tzinfo=None),
                            row.route_id,
                            row.direction_id,
                            window_start.replace(tzinfo=None),
                            window_end.replace(tzinfo=None),
                            int(row.scheduled_visits),
                            int(row.on_time_visits),
                            int(row.late_visits),
                            int(row.missed_visits),
                            float(row.on_time_rate),
                            float(row.average_delay_seconds),
                            int(row.best_rank),
                            int(row.worst_rank),
                        )
                        for row in kpis.itertuples(index=False)
                    ],
                )
        connection.commit()
        return len(kpis)
    except Exception:
        connection.rollback()
        logger.exception("Could not refresh seven-day route KPI facts")
        raise
    finally:
        connection.close()


def _load_historical_quality(
    database: Any,
    backfill_run_id: str,
    start_at: datetime,
    end_at: datetime,
    master_data: dict[str, Any],
    mysql_config: dict[str, Any],
    batch_size: int,
) -> dict[str, int]:
    raw_collection = database["historical_raw_telemetry"]
    clean_collection = database["historical_clean_telemetry"]
    detections_collection = database["historical_detected_quality_events"]
    clean_collection.create_index(
        [
            ("backfill_run_id", 1),
            ("vehicle_id", 1),
            ("event_timestamp", 1),
            ("message_id", 1),
        ]
    )
    detections_collection.create_index(
        [("backfill_run_id", 1), ("event_timestamp", 1)]
    )
    clean_collection.delete_many({"backfill_run_id": backfill_run_id})
    detections_collection.delete_many({"backfill_run_id": backfill_run_id})

    raw_query = {
        "backfill_run_id": backfill_run_id,
        "event_timestamp": {"$gte": start_at, "$lt": end_at},
    }
    raw_cursor = raw_collection.find(raw_query).sort(
        [("received_at", 1), ("message_id", 1), ("_id", 1)]
    )
    high_watermarks: dict[str, datetime] = {}
    previous_valid_messages: dict[str, dict[str, Any]] = {}
    last_message_ids: dict[str, str] = {}
    quality_dates: set[str] = set()
    occupancy_aggregates: dict[
        tuple[str, str, datetime], dict[str, int]
    ] = {}
    raw_count = 0
    clean_count = 0
    detection_count = 0
    invalid_count = 0

    while True:
        raw_batch = list(islice(raw_cursor, batch_size))
        if not raw_batch:
            break
        raw_frame = pd.DataFrame(raw_batch).rename(columns={"_id": "delivery_id"})
        raw_frame["message"] = raw_frame["raw_payload"].map(_decode_message)
        clean_operations = []
        detection_operations = []
        clean_documents = []

        for raw in raw_frame.to_dict("records"):
            raw_count += 1
            message = raw["message"]
            if not is_valid_telemetry_message(message):
                invalid_count += 1
                continue

            vehicle_id = message["vehicle_id"]
            event_timestamp = parse_telemetry_timestamp(message["timestamp"])
            quality_dates.add(event_timestamp.date().isoformat())
            duplicate = last_message_ids.get(vehicle_id) == message["message_id"]
            decision = classify_telemetry(
                message,
                high_watermark=high_watermarks.get(vehicle_id),
                previous_valid_message=previous_valid_messages.get(vehicle_id),
                duplicate=duplicate,
            )
            detected_at = datetime.now(timezone.utc)
            for anomaly_type in decision["detections"]:
                detection_id = (
                    f"{backfill_run_id}:{anomaly_type}:{message['message_id']}"
                )
                detection_operations.append(
                    ReplaceOne(
                        {"_id": detection_id},
                        {
                            "_id": detection_id,
                            "backfill_run_id": backfill_run_id,
                            "message_id": message["message_id"],
                            "vehicle_id": vehicle_id,
                            "anomaly_type": anomaly_type,
                            "event_timestamp": event_timestamp,
                            "detected_at": detected_at,
                            "details": decision["handling"] or anomaly_type,
                        },
                        upsert=True,
                    )
                )

            last_message_ids[vehicle_id] = message["message_id"]
            if not decision["accepted"]:
                continue

            document = clean_telemetry_document(
                message,
                raw["delivery_id"],
                raw["received_at"],
            )
            document["_id"] = f"{backfill_run_id}:{message['message_id']}"
            document["backfill_run_id"] = backfill_run_id
            clean_documents.append(document)
            clean_operations.append(
                ReplaceOne(
                    {"_id": document["_id"]},
                    document,
                    upsert=True,
                )
            )
            previous_message = previous_valid_messages.get(vehicle_id)
            if (
                previous_message is None
                or event_timestamp >= parse_telemetry_timestamp(
                    previous_message["timestamp"]
                )
            ):
                previous_valid_messages[vehicle_id] = message
            current_watermark = high_watermarks.get(vehicle_id)
            if current_watermark is None or event_timestamp > current_watermark:
                high_watermarks[vehicle_id] = event_timestamp

        if clean_operations:
            clean_collection.bulk_write(clean_operations, ordered=False)
            clean_count += len(clean_operations)
            _accumulate_occupancy(clean_documents, occupancy_aggregates)
        if detection_operations:
            detections_collection.bulk_write(detection_operations, ordered=False)
            detection_count += len(detection_operations)

    _write_occupancy_aggregates(occupancy_aggregates, mysql_config)
    manifest = list(
        database["historical_injection_manifest"].find(
            {
                "backfill_run_id": backfill_run_id,
                "event_timestamp": {"$gte": start_at, "$lt": end_at},
            },
            {"_id": 0, "message_id": 1, "anomaly_type": 1, "event_timestamp": 1},
        )
    )
    detections = list(
        detections_collection.find(
            {
                "backfill_run_id": backfill_run_id,
                "event_timestamp": {"$gte": start_at, "$lt": end_at},
            },
            {"_id": 0, "message_id": 1, "anomaly_type": 1, "event_timestamp": 1},
        )
    )
    summaries = evaluate_quality(
        manifest,
        detections,
        quality_dates=quality_dates,
    )
    _write_quality_summaries(summaries, mysql_config)

    clean_cursor = clean_collection.find(
        {
            "backfill_run_id": backfill_run_id,
            "event_timestamp": {"$gte": start_at, "$lt": end_at},
        }
    ).sort([("vehicle_id", 1), ("event_timestamp", 1), ("message_id", 1)])
    signature_count = 0
    while True:
        signature_batch = list(islice(clean_cursor, batch_size))
        if not signature_batch:
            break
        result = persist_signature_batch(
            signature_batch,
            master_data,
            mysql_config,
            state_table="historical_signature_vehicle_state",
        )
        signature_count += len(result["stop_visits"])

    logger.info(
        "Historical ETL run %s: %d raw, %d clean, %d detections, %d visit events, "
        "%d invalid messages",
        backfill_run_id,
        raw_count,
        clean_count,
        detection_count,
        signature_count,
        invalid_count,
    )
    return {
        "raw_messages": raw_count,
        "clean_messages": clean_count,
        "detections": detection_count,
        "signature_visits": signature_count,
        "invalid_messages": invalid_count,
    }


def run_historical_etl(
    mongo_uri: str,
    database_name: str,
    mysql_config: dict[str, Any],
    master_data: dict[str, Any],
    *,
    as_of: datetime,
    batch_size: int = 10_000,
) -> dict[str, Any]:
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("as_of must include a timezone")
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    as_of_utc = _utc_datetime(as_of)
    window_start = as_of_utc - timedelta(days=7)
    with MongoClient(mongo_uri) as client:
        database = client[database_name]
        run = next(
            iter(
                database["historical_backfill_runs"]
                .find({"status": "complete"})
                .sort("completed_at", -1)
                .limit(1)
            ),
            None,
        )
        if run is None:
            raise RuntimeError("No completed historical backfill is available")

        backfill_start = _utc_datetime(run["start_at"])
        backfill_end = _utc_datetime(run["end_at"])
        start_at = max(window_start, backfill_start)
        end_at = min(as_of_utc, backfill_end)
        if start_at >= end_at:
            raise RuntimeError(
                "The latest completed backfill does not overlap the seven-day KPI window"
            )

        ensure_quality_schema(mysql_config)
        seed_warehouse_dimensions(
            mysql_config,
            master_data,
            start_at,
            end_at,
        )
        summary = _load_historical_quality(
            database,
            run["_id"],
            start_at,
            end_at,
            master_data,
            mysql_config,
            batch_size,
        )
        summary["route_kpi_rows"] = _refresh_route_kpis(
            mysql_config,
            as_of_utc,
        )
        summary["backfill_run_id"] = run["_id"]
        summary["window_start"] = start_at.isoformat()
        summary["window_end"] = end_at.isoformat()
        return summary


def main() -> None:
    mysql_config = {
        "host": os.getenv("MYSQL_HOST", "mysql"),
        "port": int(os.getenv("MYSQL_PORT", "3306")),
        "user": os.getenv("MYSQL_USER", "root"),
        "password": os.environ["MYSQL_ROOT_PASSWORD"],
        "database": os.getenv("MYSQL_QUALITY_DATABASE", "fleet_warehouse"),
        "charset": "utf8mb4",
        "autocommit": False,
    }
    master_config = {
        **mysql_config,
        "database": os.getenv("MYSQL_MASTER_DATABASE", "fleet_master"),
    }
    master_connection = pymysql.connect(**master_config)
    try:
        from app.master_data import load_master_data_from_database

        master_data = load_master_data_from_database(master_connection)
    finally:
        master_connection.close()

    as_of_value = os.getenv("HISTORICAL_AS_OF")
    as_of = (
        _utc_datetime(as_of_value)
        if as_of_value
        else datetime.now(timezone.utc)
    )
    summary = run_historical_etl(
        os.getenv("MONGO_URI", "mongodb://mongo:27017"),
        os.getenv("MONGO_DATABASE", "bus_fleet"),
        mysql_config,
        master_data,
        as_of=as_of,
        batch_size=int(os.getenv("HISTORICAL_ETL_BATCH_SIZE", "10000")),
    )
    print(json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    main()
