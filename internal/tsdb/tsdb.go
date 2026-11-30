package tsdb

import (
	"context"
	"fmt"
	"time"

	"github.com/autostream/autostream/internal/dtc"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TelemetryRow represents a single time-series record written in batch to TimescaleDB (RF-09).
type TelemetryRow struct {
	Time             time.Time
	VIN              string
	SpeedKmh         float32
	BatterySoC       float32
	Latitude         float64
	Longitude        float64
	DriverDoorLocked bool
	DTCList          []string
	IngestLatencyMs  float64
}

// Writer manages pooled batch writes into TimescaleDB hypertables.
type Writer struct {
	pool *pgxpool.Pool
}

// NewWriter initializes a pgx connection pool against TimescaleDB.
func NewWriter(ctx context.Context, dsn string) (*Writer, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse timescaledb dsn: %w", err)
	}
	cfg.MaxConns = 16
	cfg.MinConns = 2
	cfg.MaxConnLifetime = 30 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("create timescaledb pool: %w", err)
	}
	return &Writer{pool: pool}, nil
}

// Close shuts down the connection pool.
func (w *Writer) Close() {
	if w.pool != nil {
		w.pool.Close()
	}
}

// Ping verifies database connectivity.
func (w *Writer) Ping(ctx context.Context) error {
	return w.pool.Ping(ctx)
}

// EnsureSchema idempotently initializes TimescaleDB hypertables and analytical indexes.
func (w *Writer) EnsureSchema(ctx context.Context) error {
	const ddl = `
CREATE EXTENSION IF NOT EXISTS timescaledb;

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
`
	_, err := w.pool.Exec(ctx, ddl)
	if err != nil {
		return fmt.Errorf("ensure timescaledb schema: %w", err)
	}
	return nil
}

// InsertTelemetryBatch performs high-throughput PostgreSQL binary COPY into vehicle_telemetry.
func (w *Writer) InsertTelemetryBatch(ctx context.Context, rows []TelemetryRow) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	cols := []string{
		"time",
		"vin",
		"speed_kmh",
		"battery_soc_percent",
		"latitude",
		"longitude",
		"driver_door_locked",
		"dtc_list",
		"ingest_latency_ms",
	}
	count, err := w.pool.CopyFrom(
		ctx,
		pgx.Identifier{"vehicle_telemetry"},
		cols,
		pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
			r := rows[i]
			dtcs := r.DTCList
			if dtcs == nil {
				dtcs = []string{}
			}
			return []any{
				r.Time.UTC(),
				r.VIN,
				r.SpeedKmh,
				r.BatterySoC,
				r.Latitude,
				r.Longitude,
				r.DriverDoorLocked,
				dtcs,
				r.IngestLatencyMs,
			}, nil
		}),
	)
	if err != nil {
		return 0, fmt.Errorf("copy vehicle_telemetry batch (%d rows): %w", len(rows), err)
	}
	return count, nil
}

// InsertDTCAlertBatch performs batch COPY insertion into vehicle_dtc_alerts.
func (w *Writer) InsertDTCAlertBatch(ctx context.Context, alerts []dtc.Alert) (int64, error) {
	if len(alerts) == 0 {
		return 0, nil
	}
	cols := []string{
		"detected_at",
		"alert_id",
		"vin",
		"dtc_code",
		"severity",
		"subsystem",
		"description",
		"speed_kmh",
		"battery_soc_percent",
		"latitude",
		"longitude",
		"vehicle_timestamp",
		"trace_id",
	}
	count, err := w.pool.CopyFrom(
		ctx,
		pgx.Identifier{"vehicle_dtc_alerts"},
		cols,
		pgx.CopyFromSlice(len(alerts), func(i int) ([]any, error) {
			a := alerts[i]
			return []any{
				a.DetectedAt.UTC(),
				a.AlertID,
				a.VIN,
				a.DTCCode,
				string(a.Severity),
				a.Subsystem,
				a.Description,
				a.SpeedKmh,
				a.BatterySoC,
				a.Latitude,
				a.Longitude,
				a.VehicleTimestamp.UTC(),
				a.TraceID,
			}, nil
		}),
	)
	if err != nil {
		return 0, fmt.Errorf("copy vehicle_dtc_alerts batch (%d rows): %w", len(alerts), err)
	}
	return count, nil
}
