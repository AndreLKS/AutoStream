package observability

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/eclipse/paho.golang/paho"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// InitLogger configures structured JSON logging aligned with RNF-08.
func InitLogger(serviceName, levelStr string) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(strings.TrimSpace(levelStr)) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	handler := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: level,
	})
	logger := slog.New(handler).With("service", serviceName)
	slog.SetDefault(logger)
	return logger
}

// LoggerWithTrace returns a child logger annotated with active OpenTelemetry trace/span IDs.
func LoggerWithTrace(ctx context.Context, logger *slog.Logger) *slog.Logger {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return logger
	}
	return logger.With(
		"trace_id", sc.TraceID().String(),
		"span_id", sc.SpanID().String(),
	)
}

// TraceIDFromContext returns the W3C trace ID string or empty if no valid span exists.
func TraceIDFromContext(ctx context.Context) string {
	sc := trace.SpanContextFromContext(ctx)
	if !sc.IsValid() {
		return ""
	}
	return sc.TraceID().String()
}

// InitTracer configures OpenTelemetry with OTLP gRPC export and W3C TraceContext propagation.
// When otlpEndpoint is empty, it still registers a valid local SDK TracerProvider so trace IDs
// are generated and propagated cleanly across services and tests.
func InitTracer(ctx context.Context, serviceName, otlpEndpoint string, logger *slog.Logger) (func(context.Context) error, error) {
	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceNameKey.String(serviceName),
			semconv.ServiceVersionKey.String("1.0.0"),
			semconv.DeploymentEnvironmentKey.String("autostream"),
		),
	)
	if err != nil {
		return nil, err
	}

	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.AlwaysSample()),
	}

	if strings.TrimSpace(otlpEndpoint) != "" {
		expCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		exp, expErr := otlptracegrpc.New(expCtx,
			otlptracegrpc.WithEndpoint(otlpEndpoint),
			otlptracegrpc.WithInsecure(),
		)
		if expErr != nil {
			logger.Warn("otlp exporter init failed; falling back to local trace provider", "endpoint", otlpEndpoint, "error", expErr)
		} else {
			opts = append(opts, sdktrace.WithBatcher(exp))
			logger.Info("opentelemetry OTLP gRPC trace exporter initialized", "endpoint", otlpEndpoint)
		}
	}

	tp := sdktrace.NewTracerProvider(opts...)
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	return tp.Shutdown, nil
}

// MQTTPropertiesCarrier adapts MQTT v5 UserProperties to OpenTelemetry TextMapCarrier.
type MQTTPropertiesCarrier struct {
	Props paho.UserProperties
}

func (c *MQTTPropertiesCarrier) Get(key string) string {
	return c.Props.Get(key)
}

func (c *MQTTPropertiesCarrier) Set(key, value string) {
	c.Props.Add(key, value)
}

func (c *MQTTPropertiesCarrier) Keys() []string {
	keys := make([]string, 0, len(c.Props))
	for _, p := range c.Props {
		keys = append(keys, p.Key)
	}
	return keys
}

// InjectMQTTTrace injects the active OpenTelemetry span context into MQTT v5 UserProperties.
func InjectMQTTTrace(ctx context.Context, props paho.UserProperties) paho.UserProperties {
	carrier := &MQTTPropertiesCarrier{Props: props}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.Props
}

// ExtractMQTTTrace extracts an OpenTelemetry span context from MQTT v5 UserProperties.
func ExtractMQTTTrace(ctx context.Context, props paho.UserProperties) context.Context {
	carrier := &MQTTPropertiesCarrier{Props: props}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// KafkaHeadersCarrier adapts franz-go Kafka record headers to OpenTelemetry TextMapCarrier.
type KafkaHeadersCarrier struct {
	Headers []kgo.RecordHeader
}

func (c *KafkaHeadersCarrier) Get(key string) string {
	for _, h := range c.Headers {
		if strings.EqualFold(h.Key, key) {
			return string(h.Value)
		}
	}
	return ""
}

func (c *KafkaHeadersCarrier) Set(key, value string) {
	for i := range c.Headers {
		if strings.EqualFold(c.Headers[i].Key, key) {
			c.Headers[i].Value = []byte(value)
			return
		}
	}
	c.Headers = append(c.Headers, kgo.RecordHeader{
		Key:   key,
		Value: []byte(value),
	})
}

func (c *KafkaHeadersCarrier) Keys() []string {
	keys := make([]string, 0, len(c.Headers))
	for _, h := range c.Headers {
		keys = append(keys, h.Key)
	}
	return keys
}

// ExtractKafkaTrace extracts W3C trace context from Kafka headers.
func ExtractKafkaTrace(ctx context.Context, headers []kgo.RecordHeader) context.Context {
	carrier := &KafkaHeadersCarrier{Headers: headers}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// InjectKafkaTrace injects W3C trace context into Kafka headers.
func InjectKafkaTrace(ctx context.Context, headers []kgo.RecordHeader) []kgo.RecordHeader {
	carrier := &KafkaHeadersCarrier{Headers: headers}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.Headers
}

// ExtractTraceparentString extracts a W3C trace context from a single traceparent string.
func ExtractTraceparentString(ctx context.Context, traceparent string) context.Context {
	if strings.TrimSpace(traceparent) == "" {
		return ctx
	}
	carrier := propagation.MapCarrier{"traceparent": traceparent}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// StartAdminServer exposes Prometheus /metrics, /healthz, /readyz, and optional custom handlers.
func StartAdminServer(ctx context.Context, addr string, logger *slog.Logger, readinessFn func(context.Context) error, registerExtra func(*http.ServeMux)) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if readinessFn != nil {
			checkCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			if err := readinessFn(checkCtx); err != nil {
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(map[string]string{"status": "not_ready", "error": err.Error()})
				return
			}
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]string{"status": "ready"})
	})
	if registerExtra != nil {
		registerExtra(mux)
	}

	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	go func() {
		logger.Info("admin/metrics HTTP server listening", "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("admin/metrics server failed", "addr", addr, "error", err)
		}
	}()

	go func() {
		<-ctx.Done()
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	return srv
}
