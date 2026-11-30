package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/autostream/autostream/internal/config"
	"github.com/autostream/autostream/internal/observability"
	"github.com/autostream/autostream/internal/processor"
	"github.com/autostream/autostream/internal/tsdb"
)

func main() {
	logger := observability.InitLogger("telemetry-processor", config.Env("LOG_LEVEL", "info"))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := observability.InitTracer(
		ctx,
		"telemetry-processor",
		config.Env("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		logger,
	)
	if err != nil {
		logger.Error("failed to initialize tracer", "error", err)
		os.Exit(1)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracer(shutCtx)
	}()

	dsn := config.Env("TIMESCALE_DSN", "postgres://autostream:autostream@timescaledb:5432/autostream?sslmode=disable")
	writer, err := tsdb.NewWriter(ctx, dsn)
	if err != nil {
		logger.Error("failed to initialize timescaledb writer", "error", err)
		os.Exit(1)
	}
	defer writer.Close()

	// Wait for TimescaleDB readiness and ensure hypertables exist
	for attempt := 1; attempt <= 20; attempt++ {
		if err = writer.EnsureSchema(ctx); err == nil {
			break
		}
		logger.Warn("waiting for timescaledb schema initialization", "attempt", attempt, "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
	if err != nil {
		logger.Error("could not initialize timescaledb schema", "error", err)
		os.Exit(1)
	}

	proc, err := processor.NewProcessor(processor.Config{
		KafkaBrokers:   config.EnvSlice("KAFKA_BROKERS", []string{"kafka:9092"}),
		ConsumerGroup:  config.Env("KAFKA_CONSUMER_GROUP", "telemetry-processor-tsdb-v1"),
		TelemetryTopic: config.Env("KAFKA_TELEMETRY_TOPIC", "vehicle.telemetry.raw"),
		DTCAlertsTopic: config.Env("KAFKA_DTC_ALERTS_TOPIC", "vehicle.alerts.dtc"),
		BatchSize:      config.EnvInt("TSDB_BATCH_SIZE", 500),
		FlushInterval:  config.EnvDuration("TSDB_FLUSH_INTERVAL", time.Second),
	}, writer, logger)
	if err != nil {
		logger.Error("failed to initialize telemetry-processor", "error", err)
		os.Exit(1)
	}
	defer proc.Close()

	observability.StartAdminServer(
		ctx,
		config.Env("ADMIN_ADDR", ":8083"),
		logger,
		proc.Ping,
		nil,
	)

	if err := proc.Run(ctx); err != nil && ctx.Err() == nil {
		logger.Error("telemetry-processor exited with error", "error", err)
		os.Exit(1)
	}
}
