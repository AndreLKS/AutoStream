-- AutoStream TimescaleDB Schema Initialization (RF-09)
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Time-series telemetry hypertable (COVESA VSS signals)
CREATE TABLE IF NOT EXISTS vehicle_telemetry (
    time                TIMESTAMPTZ      NOT NULL,
    vin                 VARCHAR(17)      NOT NULL,
    speed_kmh           REAL             NOT NULL,
    battery_soc_percent REAL             NOT NULL,
    latitude            DOUBLE PRECISION NOT NULL,
    longitude           DOUBLE PRECISION NOT NULL,
    driver_door_locked  BOOLEAN          NOT NULL,
    dtc_list            TEXT[]           NOT NULL DEFAULT '{}',
    ingest_latency_ms   DOUBLE PRECISION NOT NULL DEFAULT 0
);

SELECT create_hypertable('vehicle_telemetry', 'time', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_vehicle_telemetry_vin_time
    ON vehicle_telemetry (vin, time DESC);

-- Historical OBD-II DTC Alerts hypertable (RF-10)
CREATE TABLE IF NOT EXISTS vehicle_dtc_alerts (
    detected_at         TIMESTAMPTZ      NOT NULL,
    alert_id            TEXT             NOT NULL,
    vin                 VARCHAR(17)      NOT NULL,
    dtc_code            VARCHAR(16)      NOT NULL,
    severity            VARCHAR(16)      NOT NULL,
    subsystem           TEXT             NOT NULL,
    description         TEXT             NOT NULL,
    speed_kmh           REAL             NOT NULL,
    battery_soc_percent REAL             NOT NULL,
    latitude            DOUBLE PRECISION NOT NULL,
    longitude           DOUBLE PRECISION NOT NULL,
    vehicle_timestamp   TIMESTAMPTZ      NOT NULL,
    trace_id            TEXT             NOT NULL DEFAULT ''
);

SELECT create_hypertable('vehicle_dtc_alerts', 'detected_at', if_not_exists => TRUE);

CREATE INDEX IF NOT EXISTS idx_vehicle_dtc_alerts_vin_time
    ON vehicle_dtc_alerts (vin, detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_vehicle_dtc_alerts_severity_time
    ON vehicle_dtc_alerts (severity, detected_at DESC);

-- Continuous aggregate for 1-minute fleet analytics
CREATE MATERIALIZED VIEW IF NOT EXISTS vehicle_telemetry_1m
WITH (timescaledb.continuous) AS
SELECT
    time_bucket('1 minute', time) AS bucket,
    vin,
    AVG(speed_kmh)                AS avg_speed_kmh,
    MAX(speed_kmh)                AS max_speed_kmh,
    MIN(battery_soc_percent)      AS min_battery_soc,
    AVG(ingest_latency_ms)        AS avg_ingest_latency_ms,
    COUNT(*)                      AS sample_count
FROM vehicle_telemetry
GROUP BY bucket, vin
WITH NO DATA;
