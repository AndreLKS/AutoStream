package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	autostreamv1 "github.com/autostream/autostream/gen/go/autostream/v1"
	"github.com/autostream/autostream/internal/model"
	"github.com/autostream/autostream/internal/observability"
	"github.com/autostream/autostream/internal/pki"
	"github.com/autostream/autostream/internal/store"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	ErrInvalidVIN    = errors.New("invalid VIN: must be 17 ISO 3779 alphanumeric characters")
	ErrInvalidAction = errors.New("unsupported command action")
	ErrNotFound      = store.ErrNotFound
)

// Store abstracts Redis operations needed by the API Gateway.
type Store interface {
	Ping(ctx context.Context) error
	GetShadowState(ctx context.Context, vin string) (*model.VehicleShadowState, error)
	ListVehicles(ctx context.Context, limit int) ([]string, error)
	CreateCommandIfAbsent(ctx context.Context, cmd *model.CommandRecord) (*model.CommandRecord, bool, error)
	GetCommand(ctx context.Context, vin, commandID string) (*model.CommandRecord, error)
	TransitionCommand(ctx context.Context, vin, commandID string, target model.CommandStatus, msg string, at time.Time) (*model.CommandRecord, error)
}

// Metrics holds Prometheus metrics for the API Gateway.
type Metrics struct {
	HTTPRequestsTotal   *prometheus.CounterVec
	HTTPRequestDuration *prometheus.HistogramVec
	CommandsDispatched  *prometheus.CounterVec
	CommandIdempotent   prometheus.Counter
}

// NewMetrics registers API Gateway Prometheus metrics.
func NewMetrics() *Metrics {
	return &Metrics{
		HTTPRequestsTotal: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "autostream_gateway_http_requests_total",
			Help: "Total HTTP requests handled by API Gateway.",
		}, []string{"method", "route", "status"}),
		HTTPRequestDuration: promauto.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "autostream_gateway_http_request_duration_seconds",
			Help:    "HTTP request latency distribution in API Gateway.",
			Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0},
		}, []string{"method", "route"}),
		CommandsDispatched: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "autostream_gateway_commands_dispatched_total",
			Help: "Total remote commands dispatched to EMQX.",
		}, []string{"action", "outcome"}),
		CommandIdempotent: promauto.NewCounter(prometheus.CounterOpts{
			Name: "autostream_gateway_command_idempotent_hits_total",
			Help: "Total duplicate command_id requests served idempotently from Redis.",
		}),
	}
}

// Service implements shared business logic for both REST and gRPC gateway transports.
type Service struct {
	store      Store
	publisher  CommandPublisher
	commandTTL time.Duration
	metrics    *Metrics
	logger     *slog.Logger
	tracer     trace.Tracer
}

// NewService constructs the core API Gateway service.
func NewService(st Store, pub CommandPublisher, commandTTL time.Duration, metrics *Metrics, logger *slog.Logger) *Service {
	if commandTTL <= 0 {
		commandTTL = model.CommandTTL
	}
	if metrics == nil {
		metrics = NewMetrics()
	}
	return &Service{
		store:      st,
		publisher:  pub,
		commandTTL: commandTTL,
		metrics:    metrics,
		logger:     logger,
		tracer:     otel.Tracer("autostream/api-gateway"),
	}
}

// Ready checks Redis and MQTT broker readiness.
func (s *Service) Ready(ctx context.Context) error {
	if err := s.store.Ping(ctx); err != nil {
		return fmt.Errorf("redis unavailable: %w", err)
	}
	if s.publisher != nil && !s.publisher.IsConnected() {
		return fmt.Errorf("emqx mqtt publisher not connected")
	}
	return nil
}

// GetVehicleState fetches the vehicle's Shadow State directly from Redis without waking the TCU (RF-11).
func (s *Service) GetVehicleState(ctx context.Context, rawVIN string) (*model.VehicleShadowState, error) {
	vin, err := normalizeVIN(rawVIN)
	if err != nil {
		return nil, err
	}

	ctx, span := s.tracer.Start(ctx, "gateway.get_vehicle_state",
		trace.WithAttributes(attribute.String("vehicle.vin", vin)),
	)
	defer span.End()

	state, err := s.store.GetShadowState(ctx, vin)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		return nil, err
	}
	return state, nil
}

// ListVehicles returns known active VINs from Redis.
func (s *Service) ListVehicles(ctx context.Context, limit int) ([]string, error) {
	if limit <= 0 || limit > 1000 {
		limit = 100
	}
	return s.store.ListVehicles(ctx, limit)
}

// SendCommand dispatches an idempotent remote command to a vehicle with QoS 1 and 30s TTL (RF-12).
// Returns (record, createdNew, error).
func (s *Service) SendCommand(ctx context.Context, rawVIN, rawCommandID, rawAction string) (*model.CommandRecord, bool, error) {
	vin, err := normalizeVIN(rawVIN)
	if err != nil {
		return nil, false, err
	}

	action := strings.ToUpper(strings.TrimSpace(rawAction))
	if !model.AllowedActions[action] {
		return nil, false, fmt.Errorf("%w: %q (allowed: LOCK_DOORS, UNLOCK_DOORS, HONK_HORN, FLASH_LIGHTS)", ErrInvalidAction, rawAction)
	}

	commandID := strings.TrimSpace(rawCommandID)
	if commandID == "" {
		commandID = uuid.NewString()
	}

	ctx, span := s.tracer.Start(ctx, "gateway.send_command",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("vehicle.vin", vin),
			attribute.String("command.id", commandID),
			attribute.String("command.action", action),
		),
	)
	defer span.End()

	now := time.Now().UTC()
	rec := &model.CommandRecord{
		CommandID: commandID,
		VIN:       vin,
		Action:    action,
		Status:    model.CommandStatusPending,
		Message:   "dispatched to MQTT broker",
		TraceID:   observability.TraceIDFromContext(ctx),
		CreatedAt: now,
		ExpiresAt: now.Add(s.commandTTL),
	}

	stored, created, err := s.store.CreateCommandIfAbsent(ctx, rec)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return nil, false, err
	}
	if !created {
		// Idempotent hit: do NOT dispatch a duplicate MQTT message
		s.metrics.CommandIdempotent.Inc()
		span.SetAttributes(attribute.Bool("command.idempotent_replay", true))
		return stored, false, nil
	}

	protoCmd := &autostreamv1.VehicleCommand{
		CommandId: commandID,
		Vin:       vin,
		Action:    action,
		IssuedAt:  timestamppb.New(now),
	}

	ttlSec := uint32(s.commandTTL.Seconds())
	if ttlSec == 0 {
		ttlSec = 30
	}

	if err := s.publisher.PublishCommand(ctx, protoCmd, ttlSec); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		s.metrics.CommandsDispatched.WithLabelValues(action, "error").Inc()
		_, _ = s.store.TransitionCommand(ctx, vin, commandID, model.CommandStatusFailed, err.Error(), time.Now().UTC())
		return nil, false, err
	}

	s.metrics.CommandsDispatched.WithLabelValues(action, "dispatched").Inc()
	observability.LoggerWithTrace(ctx, s.logger).Info("dispatched remote vehicle command",
		"vin", vin,
		"command_id", commandID,
		"action", action,
		"ttl_seconds", ttlSec,
	)
	return stored, true, nil
}

// GetCommandStatus returns the current lifecycle status of a remote command (RF-13).
func (s *Service) GetCommandStatus(ctx context.Context, rawVIN, commandID string) (*model.CommandRecord, error) {
	vin, err := normalizeVIN(rawVIN)
	if err != nil {
		return nil, err
	}
	commandID = strings.TrimSpace(commandID)
	if commandID == "" {
		return nil, ErrNotFound
	}
	ctx, span := s.tracer.Start(ctx, "gateway.get_command_status",
		trace.WithAttributes(
			attribute.String("vehicle.vin", vin),
			attribute.String("command.id", commandID),
		),
	)
	defer span.End()

	return s.store.GetCommand(ctx, vin, commandID)
}

func normalizeVIN(raw string) (string, error) {
	vin := strings.ToUpper(strings.TrimSpace(raw))
	if !pki.VINPattern.MatchString(vin) {
		return "", ErrInvalidVIN
	}
	return vin, nil
}
