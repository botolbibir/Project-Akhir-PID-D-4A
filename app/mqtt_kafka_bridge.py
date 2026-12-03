import json
import logging
import os
from pathlib import Path

import paho.mqtt.client as mqtt
from kafka import KafkaProducer
from kafka.errors import KafkaError


logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
        key_serializer=lambda value: value.encode("utf-8"),
        value_serializer=lambda value: value,
        acks="all",
        retries=5,
    )
    client = mqtt.Client(
        mqtt.CallbackAPIVersion.VERSION2,
        client_id="bus-kota-mqtt-kafka-bridge",
    )
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    def on_connect(
        mqtt_client: mqtt.Client,
        _userdata: object,
        _flags: dict[str, object],
        reason_code: mqtt.ReasonCode,
        _properties: mqtt.Properties | None,
    ) -> None:
        if reason_code.is_failure:
            logger.error("MQTT connection failed: %s", reason_code)
            return
        mqtt_client.subscribe("bus/telemetry/+", qos=1)
        Path("/tmp/bridge-ready").touch()
        logger.info("connected to MQTT and subscribed to bus/telemetry/+")

    def on_message(
        _mqtt_client: mqtt.Client,
        _userdata: object,
        message: mqtt.MQTTMessage,
    ) -> None:
        try:
            payload = message.payload.decode("utf-8")
            envelope = json.loads(payload)
            vehicle_id = envelope["vehicle_id"]
            message_id = envelope["message_id"]
            producer.send(
                "bus-telemetry",
                key=vehicle_id,
                value=payload.encode("utf-8"),
            ).get(timeout=10)
        except (
            UnicodeDecodeError,
            json.JSONDecodeError,
            KeyError,
            KafkaError,
            TimeoutError,
        ):
            logger.exception("Could not forward MQTT payload to Kafka")
            raise

        logger.info("forwarded %s to Kafka", message_id)

    client.on_connect = on_connect
    client.on_message = on_message
    host = os.getenv("MQTT_HOST", "mqtt")
    port = int(os.getenv("MQTT_PORT", "1883"))
    client.connect(host, port, keepalive=60)
    try:
        client.loop_forever()
    finally:
        producer.flush(timeout=10)
        producer.close(timeout=10)
        client.disconnect()


if __name__ == "__main__":
    main()
