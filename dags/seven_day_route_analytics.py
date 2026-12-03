from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

import pymysql
from airflow import DAG
from airflow.operators.python import PythonOperator

from app.historical_etl import run_historical_etl
from app.master_data import load_master_data_from_database


def process_seven_day_history(**context):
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
        master_data = load_master_data_from_database(master_connection)
    finally:
        master_connection.close()

    as_of = context["data_interval_end"].astimezone(timezone.utc)
    return run_historical_etl(
        os.getenv("MONGO_URI", "mongodb://mongo:27017"),
        os.getenv("MONGO_DATABASE", "bus_fleet"),
        mysql_config,
        master_data,
        as_of=as_of,
        batch_size=int(os.getenv("HISTORICAL_ETL_BATCH_SIZE", "10000")),
    )


with DAG(
    dag_id="bus_kota_seven_day_route_analytics",
    description="Quality-check historical telemetry and refresh seven-day route KPIs",
    schedule="0 2 * * *",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=5),
    },
    tags=["bus-kota", "historical-analytics"],
) as dag:
    refresh_analytics = PythonOperator(
        task_id="clean_and_refresh_seven_day_warehouse",
        python_callable=process_seven_day_history,
    )
