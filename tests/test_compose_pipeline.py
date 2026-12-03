import base64
import json
import os
import shutil
import subprocess
import time
import unittest
import urllib.error
import urllib.request
import uuid
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MYSQL_PASSWORD = "bus-kota-integration-password"
GRAFANA_PASSWORD = "bus-kota-integration-grafana"


class ComposePipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        docker = shutil.which("docker")
        if docker is None:
            raise unittest.SkipTest("Docker is not installed")
        compose_check = subprocess.run(
            [docker, "compose", "version"],
            capture_output=True,
            text=True,
            check=False,
        )
        if compose_check.returncode != 0:
            raise unittest.SkipTest("Docker Compose v2 is not installed")

        cls.compose = [docker, "compose", "-f", "docker-compose.yml"]
        cls.environment = {
            **os.environ,
            "COMPOSE_PROJECT_NAME": f"bus-kota-test-{uuid.uuid4().hex[:8]}",
            "MYSQL_ROOT_PASSWORD": MYSQL_PASSWORD,
            "GRAFANA_ADMIN_USER": "admin",
            "GRAFANA_ADMIN_PASSWORD": GRAFANA_PASSWORD,
            "MQTT_HOST_PORT": "0",
            "MONGO_HOST_PORT": "0",
            "GRAFANA_HOST_PORT": "0",
            "SIMULATOR_SEED": "2026",
        }
        cls.addClassCleanup(cls._run_compose, "down", check=False, timeout=120)
        cls._run_compose("up", "--build", "-d", timeout=900)
        cls._wait_for_pipeline()

    @classmethod
    def _run_compose(cls, *arguments, check=True, timeout=60, environment=None):
        return subprocess.run(
            [*cls.compose, *arguments],
            cwd=PROJECT_ROOT,
            env=environment or cls.environment,
            capture_output=True,
            text=True,
            check=check,
            timeout=timeout,
        )

    @classmethod
    def _mysql_scalar(cls, database, query):
        result = cls._run_compose(
            "exec",
            "-T",
            "mysql",
            "mysql",
            "-N",
            "-uroot",
            f"-p{MYSQL_PASSWORD}",
            database,
            "-e",
            query,
        )
        return result.stdout.strip()

    @classmethod
    def _wait_for_pipeline(cls):
        deadline = time.monotonic() + 240
        last_error = "publisher has not started"
        while time.monotonic() < deadline:
            try:
                status = cls._mysql_scalar(
                    "fleet_master",
                    "SELECT CONCAT((SELECT COUNT(*) FROM corridor), ' ', "
                    "(SELECT COUNT(*) FROM route_direction), ' ', "
                    "(SELECT COUNT(*) FROM stop), ' ', "
                    "(SELECT COUNT(*) FROM vehicle))",
                )
                positions = cls._mysql_scalar(
                    "fleet_serving",
                    "SELECT COUNT(*) FROM current_bus_position",
                )
                quality_rows = cls._mysql_scalar(
                    "fleet_warehouse",
                    "SELECT COUNT(*) FROM fact_data_quality_daily",
                )
                raw_count = cls._run_compose(
                    "exec",
                    "-T",
                    "mongo",
                    "mongosh",
                    "bus_fleet",
                    "--quiet",
                    "--eval",
                    "db.raw_telemetry.countDocuments({})",
                ).stdout.strip()
                clean_count = cls._run_compose(
                    "exec",
                    "-T",
                    "mongo",
                    "mongosh",
                    "bus_fleet",
                    "--quiet",
                    "--eval",
                    "db.clean_telemetry.countDocuments({})",
                ).stdout.strip()
                if (
                    status == "3 6 48 25"
                    and positions == "25"
                    and int(raw_count) >= 25
                    and int(clean_count) >= 25
                    and int(quality_rows) >= 3
                ):
                    return
                last_error = (
                    f"master={status!r}, current positions={positions!r}, "
                    f"clean messages={clean_count!r}, raw messages={raw_count!r}, "
                    f"quality rows={quality_rows!r}"
                )
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
                last_error = str(error)
            time.sleep(3)

        logs = cls._run_compose(
            "logs",
            "--no-color",
            "--tail=80",
            check=False,
        ).stdout
        raise AssertionError(
            f"Fleet pipeline did not populate master and current-position tables: "
            f"{last_error}\n{logs}"
        )

    def test_stream_messages_are_persisted_raw(self):
        result = self._run_compose(
            "exec",
            "-T",
            "mongo",
            "mongosh",
            "bus_fleet",
            "--quiet",
            "--eval",
            "db.raw_telemetry.countDocuments({})",
        )

        self.assertGreaterEqual(int(result.stdout.strip()), 25)

    def test_quality_pipeline_keeps_raw_and_clean_separate(self):
        counts = self._run_compose(
            "exec",
            "-T",
            "mongo",
            "mongosh",
            "bus_fleet",
            "--quiet",
            "--eval",
            "JSON.stringify({raw: db.raw_telemetry.findOne({}, {_id: 0}), "
            "clean: db.clean_telemetry.findOne({}, {_id: 0})})",
        )
        result = json.loads(counts.stdout.strip())

        self.assertIn("raw_payload", result["raw"])
        self.assertIn("received_at", result["raw"])
        self.assertIn("kafka_offset", result["raw"])
        self.assertIn("event_timestamp", result["clean"])
        self.assertNotIn("raw_payload", result["clean"])
        self.assertNotIn("anomaly_type", result["clean"])
        self.assertEqual(
            self._mysql_scalar(
                "fleet_warehouse",
                "SELECT COUNT(DISTINCT anomaly_type) FROM fact_data_quality_daily",
            ),
            "3",
        )

    def test_signature_facts_and_state_are_idempotent(self):
        program = """
import os
from datetime import datetime, timedelta, timezone

from app.quality_pipeline import persist_signature_batch

master_data = {
    "routes": [{
        "route_id": "R01",
        "directions": [{
            "direction_id": "OUT",
            "geometry": [[0.0, 0.0], [0.02, 0.0]],
            "stops": [{
                "stop_id": "R01-OUT-S01",
                "stop_sequence": 1,
                "coordinates": [0.0, 0.0],
                "distance_m": 0.0,
            }],
        }],
    }],
    "schedules": [{
        "route_id": "R01",
        "direction_id": "OUT",
        "planned_speed_kmh": 20.0,
        "planned_dwell_seconds": 30,
        "timezone": "UTC",
    }],
    "thresholds": [
        {"threshold_name": "stop_geofence_meters", "threshold_value": 50},
        {"threshold_name": "corridor_alert_meters", "threshold_value": 200},
        {"threshold_name": "corridor_recovery_meters", "threshold_value": 150},
    ],
}
mysql_config = {
    "host": "mysql",
    "port": 3306,
    "user": "root",
    "password": os.environ["MYSQL_ROOT_PASSWORD"],
    "database": "fleet_warehouse",
    "charset": "utf8mb4",
    "autocommit": False,
}
departure = datetime(2026, 11, 30, 5, 0, tzinfo=timezone.utc)
trip_id = "R01-OUT-BUS-SIGTEST-20261130T050000Z"

def document(seconds, latitude=0.0):
    return {
        "message_id": f"SIGTEST:{seconds}",
        "vehicle_id": "BUS-SIGTEST",
        "route_id": "R01",
        "direction_id": "OUT",
        "trip_id": trip_id,
        "service_status": "in_service",
        "event_timestamp": departure + timedelta(seconds=seconds),
        "latitude": latitude,
        "longitude": 0.003 if latitude else 0.0,
        "speed_kmh": 20.0,
    }

arrival_batch = [document(1), document(2)]
persist_signature_batch(arrival_batch, master_data, mysql_config)
persist_signature_batch(arrival_batch, master_data, mysql_config)
outside_batch = [document(3, 0.003), document(4, 0.003), document(5, 0.003)]
persist_signature_batch(outside_batch, master_data, mysql_config)
persist_signature_batch(outside_batch, master_data, mysql_config)
recovery_batch = [document(6, 0.001), document(7, 0.001), document(8, 0.001)]
persist_signature_batch(recovery_batch, master_data, mysql_config)
"""
        self._run_compose("exec", "-T", "stream", "python", "-c", program)
        self.assertEqual(
            self._mysql_scalar(
                "fleet_warehouse",
                "SELECT COUNT(*) FROM fact_stop_visit WHERE vehicle_id='BUS-SIGTEST'",
            ),
            "1",
        )
        self.assertEqual(
            self._mysql_scalar(
                "fleet_warehouse",
                "SELECT COUNT(*) FROM fact_signature_alert "
                "WHERE vehicle_id='BUS-SIGTEST' AND alert_type='off_corridor'",
            ),
            "1",
        )
        self.assertEqual(
            self._mysql_scalar(
                "fleet_warehouse",
                "SELECT status FROM fact_signature_alert "
                "WHERE vehicle_id='BUS-SIGTEST' AND alert_type='off_corridor'",
            ),
            "resolved",
        )

    def test_historical_etl_reloads_facts_idempotently(self):
        start_at = "2026-11-27T00:00:00Z"
        as_of = "2026-11-27T00:02:00Z"
        environment = {
            **self.environment,
            "BACKFILL_START_AT": start_at,
            "BACKFILL_DURATION_SECONDS": "120",
            "BACKFILL_BATCH_SIZE": "500",
            "HISTORICAL_AS_OF": as_of,
            "HISTORICAL_ETL_BATCH_SIZE": "500",
            "ANOMALY_RATE": "0",
        }
        self._run_compose(
            "--profile",
            "backfill",
            "run",
            "--rm",
            "historical-backfill",
            timeout=300,
            environment=environment,
        )
        self._run_compose(
            "--profile",
            "etl",
            "run",
            "--rm",
            "historical-etl",
            timeout=300,
            environment=environment,
        )
        first_counts = self._mysql_scalar(
            "fleet_warehouse",
            "SELECT CONCAT("
            "(SELECT COUNT(*) FROM fact_stop_visit WHERE scheduled_arrival_at "
            ">= '2026-11-27 00:00:00' AND scheduled_arrival_at < '2026-11-28 00:00:00'), "
            "' ', (SELECT COUNT(*) FROM fact_occupancy_15m WHERE window_start "
            ">= '2026-11-27 00:00:00' AND window_start < '2026-11-28 00:00:00'), "
            "' ', (SELECT COUNT(*) FROM fact_route_kpi_7d WHERE as_of = "
            "'2026-11-27 00:02:00'))",
        )
        self._run_compose(
            "--profile",
            "etl",
            "run",
            "--rm",
            "historical-etl",
            timeout=300,
            environment=environment,
        )
        repeated_counts = self._mysql_scalar(
            "fleet_warehouse",
            "SELECT CONCAT("
            "(SELECT COUNT(*) FROM fact_stop_visit WHERE scheduled_arrival_at "
            ">= '2026-11-27 00:00:00' AND scheduled_arrival_at < '2026-11-28 00:00:00'), "
            "' ', (SELECT COUNT(*) FROM fact_occupancy_15m WHERE window_start "
            ">= '2026-11-27 00:00:00' AND window_start < '2026-11-28 00:00:00'), "
            "' ', (SELECT COUNT(*) FROM fact_route_kpi_7d WHERE as_of = "
            "'2026-11-27 00:02:00'))",
        )

        self.assertEqual(first_counts, repeated_counts)
        visit_count, occupancy_count, kpi_count = map(int, first_counts.split())
        self.assertGreater(visit_count, 0)
        self.assertGreater(occupancy_count, 0)
        self.assertGreater(kpi_count, 0)
        self.assertEqual(
            self._mysql_scalar(
                "fleet_warehouse",
                "SELECT CONCAT((SELECT COUNT(*) FROM dim_vehicle), ' ', "
                "(SELECT COUNT(*) FROM dim_route_direction), ' ', "
                "(SELECT COUNT(*) FROM dim_stop))",
            ),
            "25 6 48",
        )
        self.assertTrue(
            self._mysql_scalar(
                "fleet_warehouse",
                "SELECT COUNT(*) FROM fact_alert",
            ).isdigit()
        )
        self.assertEqual(
            self._run_compose(
                "exec",
                "-T",
                "mongo",
                "mongosh",
                "bus_fleet",
                "--quiet",
                "--eval",
                "db.historical_backfill_runs.findOne({status: 'complete'}).base_messages",
            ).stdout.strip(),
            "3000",
        )

    def test_grafana_provisions_a_geomap_for_all_current_bus_positions(self):
        port_result = self._run_compose("port", "grafana", "3000")
        host_port = port_result.stdout.strip().rsplit(":", 1)[1]
        request = urllib.request.Request(
            f"http://127.0.0.1:{host_port}/api/dashboards/uid/bus-kota-live"
        )
        credentials = base64.b64encode(
            f"admin:{GRAFANA_PASSWORD}".encode("utf-8")
        ).decode("ascii")
        request.add_header("Authorization", f"Basic {credentials}")

        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(request, timeout=5) as response:
                    dashboard = json.load(response)["dashboard"]
                break
            except (urllib.error.URLError, json.JSONDecodeError):
                time.sleep(2)
        else:
            self.fail("Grafana did not provision the live fleet dashboard")

        geomap_panels = [
            panel for panel in dashboard["panels"] if panel["type"] == "geomap"
        ]
        self.assertEqual(len(geomap_panels), 1)
        query = geomap_panels[0]["targets"][0]["rawSql"].lower()
        self.assertIn("current_bus_position", query)
        self.assertNotIn("where", query)
        signature_panels = {
            panel["title"]: panel for panel in dashboard["panels"]
            if panel["type"] == "table"
        }
        self.assertIn("Kunjungan halte terbaru", signature_panels)
        self.assertIn("Alert signature terbaru", signature_panels)
        self.assertIn(
            "fact_stop_visit",
            signature_panels["Kunjungan halte terbaru"]["targets"][0]["rawSql"],
        )
        self.assertIn(
            "fact_alert",
            signature_panels["Alert signature terbaru"]["targets"][0]["rawSql"],
        )
        panel_titles = {panel["title"] for panel in dashboard["panels"]}
        self.assertTrue(
            {
                "Tren ketepatan waktu — 7 hari",
                "Tren okupansi — 15 menit",
                "Alert signature — 7 hari",
                "Kualitas data — 7 hari",
                "Peringkat koridor dan arah — 7 hari",
            }.issubset(panel_titles)
        )
        self.assertEqual(
            dashboard["templating"]["list"][0]["name"],
            "direction",
        )


if __name__ == "__main__":
    unittest.main()
