package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/autostream/autostream/internal/config"
	"github.com/autostream/autostream/internal/observability"
	"github.com/autostream/autostream/internal/store"
	"github.com/autostream/autostream/internal/twin"
	"github.com/redis/go-redis/v9"
)

func main() {
	logger := observability.InitLogger("twin-engine", config.Env("LOG_LEVEL", "info"))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := observability.InitTracer(
		ctx,
		"twin-engine",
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

	redisClient := redis.NewClient(&redis.Options{
		Addr:     config.Env("REDIS_ADDR", "redis:6379"),
		Password: config.Env("REDIS_PASSWORD", ""),
		DB:       config.EnvInt("REDIS_DB", 0),
	})
	defer redisClient.Close()

	redisStore := store.NewRedisStore(redisClient)

	engine, err := twin.NewEngine(twin.Config{
		KafkaBrokers:       config.EnvSlice("KAFKA_BROKERS", []string{"kafka:9092"}),
		ConsumerGroup:      config.Env("KAFKA_CONSUMER_GROUP", "twin-engine-v1"),
		TelemetryTopic:     config.Env("KAFKA_TELEMETRY_TOPIC", "vehicle.telemetry.raw"),
		CommandAckTopic:    config.Env("KAFKA_COMMAND_ACK_TOPIC", "vehicle.commands.ack"),
		CommandEventsTopic: config.Env("KAFKA_COMMAND_EVENTS_TOPIC", "vehicle.commands.events"),
		DTCAlertsTopic:     config.Env("KAFKA_DTC_ALERTS_TOPIC", "vehicle.alerts.dtc"),
	}, redisStore, logger)
	if err != nil {
		logger.Error("failed to create digital twin engine", "error", err)
		os.Exit(1)
	}
	defer engine.Close()

	observability.StartAdminServer(
		ctx,
		config.Env("ADMIN_ADDR", ":8082"),
		logger,
		engine.Ping,
		nil,
	)

	if err := engine.Run(ctx); err != nil && ctx.Err() == nil {
		logger.Error("digital twin engine exited with error", "error", err)
		os.Exit(1)
	}
}
