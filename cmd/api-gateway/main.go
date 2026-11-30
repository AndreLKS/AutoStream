package main

import (
	"context"
	"errors"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/autostream/autostream/internal/config"
	"github.com/autostream/autostream/internal/gateway"
	"github.com/autostream/autostream/internal/observability"
	"github.com/autostream/autostream/internal/store"
	"github.com/redis/go-redis/v9"
)

func main() {
	logger := observability.InitLogger("api-gateway", config.Env("LOG_LEVEL", "info"))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracer, err := observability.InitTracer(
		ctx,
		"api-gateway",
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

	certsDir := config.Env("CERTS_DIR", "/certs")
	pub, err := gateway.NewMQTTCommandPublisher(ctx, gateway.MQTTPublisherConfig{
		BrokerURL:  config.Env("MQTT_BROKER_URL", "tls://emqx:8883"),
		ServerName: config.Env("MQTT_TLS_SERVER_NAME", "emqx"),
		CAFile:     config.Env("MQTT_CA_FILE", filepath.Join(certsDir, "ca.pem")),
		CertFile:   config.Env("MQTT_CERT_FILE", filepath.Join(certsDir, "api-gateway.pem")),
		KeyFile:    config.Env("MQTT_KEY_FILE", filepath.Join(certsDir, "api-gateway.key")),
		ClientID:   config.Env("MQTT_CLIENT_ID", "autostream-api-gateway"),
	}, logger)
	if err != nil {
		logger.Error("failed to initialize EMQX mTLS command publisher", "error", err)
		os.Exit(1)
	}
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = pub.Close(shutCtx)
	}()

	cmdTTL := config.EnvDuration("COMMAND_TTL", 30*time.Second)
	svc := gateway.NewService(redisStore, pub, cmdTTL, gateway.NewMetrics(), logger)

	// Start REST API server
	httpAddr := config.Env("HTTP_ADDR", ":8080")
	httpSrv := &http.Server{
		Addr:              httpAddr,
		Handler:           gateway.NewHTTPHandler(svc, logger),
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("REST API Gateway listening", "addr", httpAddr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("REST server failed", "error", err)
			stop()
		}
	}()

	// Start gRPC API server
	grpcAddr := config.Env("GRPC_ADDR", ":9090")
	grpcLis, err := net.Listen("tcp", grpcAddr)
	if err != nil {
		logger.Error("failed to listen gRPC", "addr", grpcAddr, "error", err)
		os.Exit(1)
	}
	grpcSrv := gateway.NewGRPCServer(svc)
	go func() {
		logger.Info("gRPC API Gateway listening", "addr", grpcAddr)
		if err := grpcSrv.Serve(grpcLis); err != nil {
			logger.Error("gRPC server failed", "error", err)
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down API Gateway...")
	grpcSrv.GracefulStop()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
}
