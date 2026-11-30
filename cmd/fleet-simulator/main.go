package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/autostream/autostream/internal/config"
	"github.com/autostream/autostream/internal/observability"
	"github.com/autostream/autostream/internal/simulator"
)

func main() {
	logger := observability.InitLogger("fleet-simulator", config.Env("LOG_LEVEL", "info"))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := observability.InitTracer(
		ctx,
		"fleet-simulator",
		config.Env("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
		logger,
	)
	if err != nil {
		logger.Error("failed to initialize OpenTelemetry tracer", "error", err)
		os.Exit(1)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = shutdownTracer(shutCtx)
	}()

	fleetCfg := simulator.FleetConfig{
		BrokerURL:          config.Env("MQTT_BROKER_URL", "tls://emqx:8883"),
		ServerName:         config.Env("MQTT_TLS_SERVER_NAME", "emqx"),
		CertsDir:           config.Env("CERTS_DIR", "/certs"),
		VehicleCount:       config.EnvInt("VEHICLE_COUNT", 500),
		TelemetryInterval:  config.EnvDuration("TELEMETRY_INTERVAL", 2*time.Second),
		StartupRamp:        config.EnvDuration("STARTUP_RAMP", 5*time.Second),
		AnomalyProbability: config.EnvFloat("ANOMALY_PROBABILITY", 0.001),
	}

	fleet, err := simulator.NewFleet(fleetCfg, logger)
	if err != nil {
		logger.Error("failed to initialize virtual TCU fleet", "error", err)
		os.Exit(1)
	}

	adminAddr := config.Env("ADMIN_ADDR", ":8081")
	observability.StartAdminServer(
		ctx,
		adminAddr,
		logger,
		func(_ context.Context) error {
			if fleet.ConnectedCount() == 0 {
				return fmt.Errorf("no virtual vehicles connected yet")
			}
			return nil
		},
		fleet.RegisterAdminRoutes,
	)

	fleet.Run(ctx)
}
