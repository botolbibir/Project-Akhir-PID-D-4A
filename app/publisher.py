from __future__ import annotations

import json
import heapq
import logging
import os
import time
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
import pymysql
from pymongo import MongoClient, ReplaceOne

from app.data_quality import inject_anomalies
from app.fleet_simulator import FleetSimulator
from app.master_data import load_master_data_from_database


logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def _load_simulator() -> FleetSimulator:
    connection = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "mysql"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.environ["MYSQL_ROOT_PASSWORD"],
        database=os.getenv("MYSQL_MASTER_DATABASE", "fleet_master"),
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
    )
    try:
        master_data = load_master_data_from_database(connection)
    finally:
        connection.close()

    return FleetSimulator(
        master_data,
        seed=int(os.getenv("SIMULATOR_SEED", "2026")),
    )


def main() -> None:
    simulator = _load_simulator()
    host = os.getenv("MQTT_HOST", "mqtt")
    port = int(os.getenv("MQTT_PORT", "1883"))
    interval = float(os.getenv("PUBLISH_INTERVAL_SECONDS", "1"))
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id="bus-kota-fleet-simulator",
    )
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    while True:
        try:
            client.connect(host, port, keepalive=60)
            break
        except OSError:
            logger.exception("Could not connect to MQTT broker at %s:%s", host, port)
            time.sleep(2)

    client.loop_start()
    mongo_client = MongoClient(os.getenv("MONGO_URI", "mongodb://mongo:27017"))
    manifest_collection = mongo_client[
        os.getenv("MONGO_DATABASE", "bus_fleet")
    ]["injection_manifest"]
    delivery_queue = []
    delivery_sequence = 0

    def publish_due_messages(now: float) -> None:
        while delivery_queue and delivery_queue[0][0] <= now:
            _, _, message = heapq.heappop(delivery_queue)
            result = client.publish(
                f"bus/telemetry/{message['vehicle_id']}",
                json.dumps(message, separators=(",", ":")),
                qos=1,
            )
            if result.rc != mqtt.MQTT_ERR_SUCCESS:
                raise RuntimeError(
                    f"MQTT publish failed for {message['message_id']}: "
                    f"{mqtt.error_string(result.rc)}"
                )
            result.wait_for_publish(timeout=10)

    try:
        next_publish = time.monotonic()
        while True:
            sampled_at = datetime.now(timezone.utc).replace(microsecond=0)
            messages = simulator.sample_at(sampled_at)
            manifest_updates = []
            for message in messages:
                injected, delay_seconds, anomaly_types, manifest = inject_anomalies(
                    message,
                    seed=simulator.seed,
                )
                for entry in manifest:
                    manifest_updates.append(
                        ReplaceOne(
                            {
                                "_id": f"{entry['anomaly_type']}:{entry['message_id']}"
                            },
                            {
                                "_id": f"{entry['anomaly_type']}:{entry['message_id']}",
                                **entry,
                                "event_timestamp": datetime.fromisoformat(
                                    entry["event_timestamp"].replace("Z", "+00:00")
                                ),
                            },
                            upsert=True,
                        )
                    )

                due_at = time.monotonic() + delay_seconds
                heapq.heappush(
                    delivery_queue,
                    (due_at, delivery_sequence, injected),
                )
                delivery_sequence += 1
                if "duplicate" in anomaly_types:
                    heapq.heappush(
                        delivery_queue,
                        (due_at + 0.01, delivery_sequence, injected),
                    )
                    delivery_sequence += 1

            if manifest_updates:
                manifest_collection.bulk_write(manifest_updates, ordered=False)
            publish_due_messages(time.monotonic())
            logger.info(
                "scheduled %d vehicle positions at %s (%d delayed deliveries queued)",
                len(messages),
                sampled_at.isoformat(),
                len(delivery_queue),
            )

            next_publish += interval
            time.sleep(max(0, next_publish - time.monotonic()))
    finally:
        client.loop_stop()
        client.disconnect()
        mongo_client.close()


if __name__ == "__main__":
    main()
