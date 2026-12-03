CREATE DATABASE IF NOT EXISTS fleet_master
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_0900_ai_ci;

CREATE DATABASE IF NOT EXISTS fleet_serving
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_0900_ai_ci;

CREATE DATABASE IF NOT EXISTS fleet_warehouse
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_0900_ai_ci;

CREATE TABLE IF NOT EXISTS fleet_serving.current_bus_position (
  vehicle_id VARCHAR(16) NOT NULL PRIMARY KEY,
  device_id VARCHAR(16) NOT NULL,
  route_id VARCHAR(8) NOT NULL,
  direction_id VARCHAR(8) NOT NULL,
  trip_id VARCHAR(64) NULL,
  event_timestamp DATETIME(6) NOT NULL,
  latitude DECIMAL(10, 7) NOT NULL,
  longitude DECIMAL(10, 7) NOT NULL,
  speed_kmh DECIMAL(6, 2) NOT NULL,
  heading DECIMAL(6, 2) NOT NULL,
  occupancy TINYINT UNSIGNED NOT NULL,
  service_status VARCHAR(16) NOT NULL,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    ON UPDATE CURRENT_TIMESTAMP,
  KEY idx_current_position_route (route_id, direction_id),
  KEY idx_current_position_timestamp (event_timestamp)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.fact_data_quality_daily (
  quality_date DATE NOT NULL,
  anomaly_type VARCHAR(24) NOT NULL,
  injected_count INT UNSIGNED NOT NULL,
  caught_count INT UNSIGNED NOT NULL,
  missed_count INT UNSIGNED NOT NULL,
  false_positive_count INT UNSIGNED NOT NULL,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (quality_date, anomaly_type)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.fact_historical_data_quality_daily (
  quality_date DATE NOT NULL,
  anomaly_type VARCHAR(24) NOT NULL,
  injected_count INT UNSIGNED NOT NULL,
  caught_count INT UNSIGNED NOT NULL,
  missed_count INT UNSIGNED NOT NULL,
  false_positive_count INT UNSIGNED NOT NULL,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (quality_date, anomaly_type)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.fact_occupancy_15m (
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
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.fact_route_kpi_7d (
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
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.fact_stop_visit (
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
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.fact_signature_alert (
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
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.signature_vehicle_state (
  vehicle_id VARCHAR(16) NOT NULL PRIMARY KEY,
  state_json JSON NOT NULL,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.historical_signature_vehicle_state (
  vehicle_id VARCHAR(16) NOT NULL PRIMARY KEY,
  state_json JSON NOT NULL,
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
    ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.dim_vehicle (
  vehicle_id VARCHAR(16) NOT NULL PRIMARY KEY,
  device_id VARCHAR(16) NOT NULL,
  route_id VARCHAR(8) NOT NULL,
  initial_direction_id VARCHAR(8) NOT NULL,
  capacity TINYINT UNSIGNED NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.dim_route_direction (
  route_id VARCHAR(8) NOT NULL,
  direction_id VARCHAR(8) NOT NULL,
  route_name VARCHAR(120) NOT NULL,
  direction_name VARCHAR(32) NOT NULL,
  geometry_geojson JSON NOT NULL,
  PRIMARY KEY (route_id, direction_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.dim_stop (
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
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS fleet_warehouse.dim_time (
  date_key DATE NOT NULL PRIMARY KEY,
  year SMALLINT UNSIGNED NOT NULL,
  quarter TINYINT UNSIGNED NOT NULL,
  month TINYINT UNSIGNED NOT NULL,
  day_of_month TINYINT UNSIGNED NOT NULL,
  day_of_week TINYINT UNSIGNED NOT NULL,
  week_of_year TINYINT UNSIGNED NOT NULL,
  day_name VARCHAR(12) NOT NULL
) ENGINE=InnoDB;

CREATE OR REPLACE VIEW fleet_warehouse.fact_alert AS
SELECT alert_id, alert_type, vehicle_id, route_id, direction_id, trip_id,
       visit_id, status, started_at, resolved_at, details, updated_at
FROM fleet_warehouse.fact_signature_alert;

CREATE OR REPLACE VIEW fleet_warehouse.fact_stop_visit_star AS
SELECT f.visit_id, f.vehicle_id, v.device_id, v.capacity,
       f.route_id, r.route_name, f.direction_id, r.direction_name,
       f.trip_id, f.stop_id, s.stop_name, s.stop_sequence,
       t.date_key, f.scheduled_arrival_at, f.arrival_at, f.departure_at,
       f.status, f.lateness_seconds
FROM fleet_warehouse.fact_stop_visit AS f
LEFT JOIN fleet_warehouse.dim_vehicle AS v
  ON v.vehicle_id = f.vehicle_id
LEFT JOIN fleet_warehouse.dim_route_direction AS r
  ON r.route_id = f.route_id AND r.direction_id = f.direction_id
LEFT JOIN fleet_warehouse.dim_stop AS s
  ON s.stop_id = f.stop_id
LEFT JOIN fleet_warehouse.dim_time AS t
  ON t.date_key = DATE(f.scheduled_arrival_at);

CREATE OR REPLACE VIEW fleet_warehouse.fact_alert_star AS
SELECT f.alert_id, f.alert_type, f.vehicle_id, v.device_id,
       f.route_id, r.route_name, f.direction_id, r.direction_name,
       f.trip_id, f.visit_id, f.status, f.started_at, f.resolved_at,
       f.details, t.date_key
FROM fleet_warehouse.fact_alert AS f
LEFT JOIN fleet_warehouse.dim_vehicle AS v
  ON v.vehicle_id = f.vehicle_id
LEFT JOIN fleet_warehouse.dim_route_direction AS r
  ON r.route_id = f.route_id AND r.direction_id = f.direction_id
LEFT JOIN fleet_warehouse.dim_time AS t
  ON t.date_key = DATE(f.started_at);
