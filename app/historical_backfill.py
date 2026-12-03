from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Iterator

from app.data_quality import DEFAULT_ANOMALY_RATE, inject_anomalies
from app.fleet_simulator import FleetSimulator


DEFAULT_BACKFILL_DURATION = timedelta(days=7)
DEFAULT_BACKFILL_BATCH_SIZE = 10_000
logger = logging.getLogger(__name__)


def iter_backfill_batches(
    master_data: dict[str, Any],
    start_at: datetime,
    *,
    duration: timedelta = DEFAULT_BACKFILL_DURATION,
    batch_size: int = DEFAULT_BACKFILL_BATCH_SIZE,
    seed: int = 2026,
) -> Iterator[list[dict[str, Any]]]:
    if start_at.tzinfo is None or start_at.utcoffset() is None:
        raise ValueError("start_at must include a timezone")
    if start_at.microsecond:
        raise ValueError("start_at must align to a whole second")
    duration_seconds = duration.total_seconds()
    if duration_seconds <= 0 or not duration_seconds.is_integer():
        raise ValueError("duration must be a positive whole number of seconds")
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    simulator = FleetSimulator(master_data, seed=seed)
    start_utc = start_at.astimezone(timezone.utc)
    batch: list[dict[str, Any]] = []
    for offset in range(int(duration_seconds)):
        sampled_at = start_utc + timedelta(seconds=offset)
        batch.extend(simulator.sample_at(sampled_at))
        while len(batch) >= batch_size:
            yield batch[:batch_size]
            batch = batch[batch_size:]
    if batch:
        yield batch


def write_backfill_to_mongo(
    database: Any,
    master_data: dict[str, Any],
    start_at: datetime,
    *,
    duration: timedelta = DEFAULT_BACKFILL_DURATION,
    batch_size: int = DEFAULT_BACKFILL_BATCH_SIZE,
    seed: int = 2026,
    anomaly_rate: float = DEFAULT_ANOMALY_RATE,
) -> dict[str, Any]:
    from pymongo import ReplaceOne

    if start_at.tzinfo is None or start_at.utcoffset() is None:
        raise ValueError("start_at must include a timezone")
    if start_at.microsecond:
        raise ValueError("start_at must align to a whole second")
    duration_seconds = duration.total_seconds()
    if duration_seconds <= 0 or not duration_seconds.is_integer():
        raise ValueError("duration must be a positive whole number of seconds")
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    if not 0 <= anomaly_rate <= 1:
        raise ValueError("anomaly_rate must be between 0 and 1")
    start_utc = start_at.astimezone(timezone.utc)
    run_id = (
        f"{start_utc.isoformat()}:{int(duration_seconds)}:"
        f"{seed}:{anomaly_rate:.8g}"
    )
    raw_collection = database["historical_raw_telemetry"]
    manifest_collection = database["historical_injection_manifest"]
    runs_collection = database["historical_backfill_runs"]
    raw_collection.create_index(
        [
            ("backfill_run_id", 1),
            ("received_at", 1),
            ("message_id", 1),
            ("_id", 1),
        ]
    )
    raw_collection.create_index([("backfill_run_id", 1), ("event_timestamp", 1)])
    manifest_collection.create_index(
        [("backfill_run_id", 1), ("event_timestamp", 1)]
    )
    runs_collection.create_index([("status", 1), ("completed_at", -1)])
    runs_collection.replace_one(
        {"_id": run_id},
        {
            "_id": run_id,
            "start_at": start_utc,
            "end_at": start_utc + duration,
            "seed": seed,
            "anomaly_rate": anomaly_rate,
            "status": "running",
            "started_at": datetime.now(timezone.utc),
        },
        upsert=True,
    )

    base_message_count = 0
    delivery_count = 0
    anomaly_counts: dict[str, int] = {}
    for messages in iter_backfill_batches(
        master_data,
        start_utc,
        duration=duration,
        batch_size=batch_size,
        seed=seed,
    ):
        raw_operations = []
        manifest_operations = []
        for message in messages:
            base_message_count += 1
            injected, delay_seconds, anomaly_types, manifest = inject_anomalies(
                message,
                seed=seed,
                rate=anomaly_rate,
            )
            event_timestamp = datetime.fromisoformat(
                message["timestamp"].replace("Z", "+00:00")
            ).astimezone(timezone.utc)
            received_at = event_timestamp + timedelta(seconds=delay_seconds)
            copies = 2 if "duplicate" in anomaly_types else 1
            for copy_index in range(copies):
                delivery_id = (
                    f"{run_id}:{message['message_id']}:{copy_index}"
                )
                raw_operations.append(
                    ReplaceOne(
                        {"_id": delivery_id},
                        {
                            "_id": delivery_id,
                            "backfill_run_id": run_id,
                            "message_id": message["message_id"],
                            "raw_payload": json.dumps(
                                injected,
                                separators=(",", ":"),
                            ),
                            "event_timestamp": event_timestamp,
                            "received_at": received_at,
                        },
                        upsert=True,
                    )
                )
            delivery_count += copies
            for anomaly in anomaly_types:
                anomaly_counts[anomaly] = anomaly_counts.get(anomaly, 0) + 1
            for entry in manifest:
                manifest_id = (
                    f"{run_id}:{entry['anomaly_type']}:{entry['message_id']}"
                )
                manifest_operations.append(
                    ReplaceOne(
                        {"_id": manifest_id},
                        {"_id": manifest_id, "backfill_run_id": run_id, **entry},
                        upsert=True,
                    )
                )

        if raw_operations:
            raw_collection.bulk_write(raw_operations, ordered=False)
        if manifest_operations:
            manifest_collection.bulk_write(manifest_operations, ordered=False)

    summary = {
        "backfill_run_id": run_id,
        "base_messages": base_message_count,
        "raw_deliveries": delivery_count,
        "anomaly_counts": anomaly_counts,
        "status": "complete",
        "completed_at": datetime.now(timezone.utc),
    }
    runs_collection.replace_one(
        {"_id": run_id},
        {
            "_id": run_id,
            "start_at": start_utc,
            "end_at": start_utc + duration,
            "seed": seed,
            "anomaly_rate": anomaly_rate,
            **summary,
        },
        upsert=True,
    )
    logger.info("Historical backfill stored: %s", summary)
    return summary


def main() -> None:
    import pymysql
    from pymongo import MongoClient

    from app.master_data import load_master_data_from_database

    start_value = os.getenv("BACKFILL_START_AT")
    if start_value:
        start_at = datetime.fromisoformat(start_value.replace("Z", "+00:00"))
    else:
        start_at = datetime.now(timezone.utc) - DEFAULT_BACKFILL_DURATION
        start_at = start_at.replace(microsecond=0)
    if start_at.tzinfo is None or start_at.utcoffset() is None:
        raise ValueError("BACKFILL_START_AT must include a timezone")

    mysql_config = {
        "host": os.getenv("MYSQL_HOST", "mysql"),
        "port": int(os.getenv("MYSQL_PORT", "3306")),
        "user": os.getenv("MYSQL_USER", "root"),
        "password": os.environ["MYSQL_ROOT_PASSWORD"],
        "database": os.getenv("MYSQL_MASTER_DATABASE", "fleet_master"),
        "charset": "utf8mb4",
        "autocommit": False,
    }
    master_connection = pymysql.connect(**mysql_config)
    try:
        master_data = load_master_data_from_database(master_connection)
    finally:
        master_connection.close()

    seed = int(os.getenv("SIMULATOR_SEED", "2026"))
    batch_size = int(
        os.getenv("BACKFILL_BATCH_SIZE", str(DEFAULT_BACKFILL_BATCH_SIZE))
    )
    duration = timedelta(
        seconds=int(
            os.getenv(
                "BACKFILL_DURATION_SECONDS",
                str(int(DEFAULT_BACKFILL_DURATION.total_seconds())),
            )
        )
    )
    anomaly_rate = float(os.getenv("ANOMALY_RATE", str(DEFAULT_ANOMALY_RATE)))
    with MongoClient(os.getenv("MONGO_URI", "mongodb://mongo:27017")) as client:
        summary = write_backfill_to_mongo(
            client[os.getenv("MONGO_DATABASE", "bus_fleet")],
            master_data,
            start_at,
            duration=duration,
            batch_size=batch_size,
            seed=seed,
            anomaly_rate=anomaly_rate,
        )
    print(json.dumps(summary, sort_keys=True, default=str))


if __name__ == "__main__":
    main()
