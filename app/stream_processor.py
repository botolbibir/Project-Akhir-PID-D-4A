from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pymysql
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col

from app.master_data import load_master_data_from_database
from app.quality_pipeline import (
    ensure_quality_schema,
    process_telemetry_batch,
    seed_warehouse_dimensions,
)


logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


def _process_batch(
    batch: DataFrame,
    batch_id: int,
    *,
    mongo_uri: str,
    database_name: str,
    mysql_config: dict[str, Any],
    quality_mysql_config: dict[str, Any],
    master_data: dict[str, Any],
) -> None:
    process_telemetry_batch(
        batch,
        batch_id,
        mongo_uri=mongo_uri,
        database_name=database_name,
        mysql_config=mysql_config,
        quality_mysql_config=quality_mysql_config,
        master_data=master_data,
    )


def main() -> None:
    mongo_uri = os.getenv("MONGO_URI", "mongodb://mongo:27017")
    database_name = os.getenv("MONGO_DATABASE", "bus_fleet")
    mysql_config = {
        "host": os.getenv("MYSQL_HOST", "mysql"),
        "port": int(os.getenv("MYSQL_PORT", "3306")),
        "user": os.getenv("MYSQL_USER", "root"),
        "password": os.environ["MYSQL_ROOT_PASSWORD"],
        "database": os.getenv("MYSQL_POSITION_DATABASE", "fleet_serving"),
        "charset": "utf8mb4",
        "autocommit": False,
    }
    quality_mysql_config = {
        **mysql_config,
        "database": os.getenv("MYSQL_QUALITY_DATABASE", "fleet_warehouse"),
    }
    master_mysql_config = {
        **mysql_config,
        "database": os.getenv("MYSQL_MASTER_DATABASE", "fleet_master"),
    }
    ensure_quality_schema(quality_mysql_config)
    master_connection = pymysql.connect(**master_mysql_config)
    try:
        master_data = load_master_data_from_database(master_connection)
    finally:
        master_connection.close()
    now = datetime.now(timezone.utc)
    seed_warehouse_dimensions(
        quality_mysql_config,
        master_data,
        now,
        now,
    )
    kafka_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "bus-telemetry")
    checkpoint_root = os.getenv("CHECKPOINT_ROOT", "/checkpoints")

    spark = (
        SparkSession.builder.appName("bus-kota-telemetry-quality")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))

    kafka_messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_servers)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .load()
        .select("topic", "partition", "offset", col("value").cast("string").alias("value"))
    )
    query = (
        kafka_messages.writeStream.queryName("bus-kota-raw-and-clean-telemetry")
        .foreachBatch(
            lambda batch, batch_id: _process_batch(
                batch,
                batch_id,
                mongo_uri=mongo_uri,
                database_name=database_name,
                mysql_config=mysql_config,
                quality_mysql_config=quality_mysql_config,
                master_data=master_data,
            )
        )
        .outputMode("append")
        .option("checkpointLocation", f"{checkpoint_root}/quality-pipeline")
        .start()
    )

    if not query.isActive:
        raise RuntimeError("The telemetry quality streaming query failed to start")

    Path("/tmp/spark-ready").touch()
    logger.info("Spark telemetry quality pipeline is running")
    query.awaitTermination()


if __name__ == "__main__":
    main()
