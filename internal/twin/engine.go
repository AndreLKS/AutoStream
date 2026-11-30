package twin

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	autostreamv1 "github.com/autostream/autostream/gen/go/autostream/v1"
	"github.com/autostream/autostream/internal/codec"
	"github.com/autostream/autostream/internal/dtc"
	"github.com/autostream/autostream/internal/model"
	"github.com/autostream/autostream/internal/observability"
	"github.com/autostream/autostream/internal/store"
	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// Config configures the Digital Twin Engine Kafka consumer/producer and Redis store.
type Config struct {
	KafkaBrokers       []string
	ConsumerGroup      string
	TelemetryTopic     string
	CommandAckTopic    string
	CommandEventsTopic string
	DTCAlertsTopic     string
}

// Metrics holds Prometheus instrumentation for the Digital Twin Engine (RNF-03, RNF-04, RNF-08).
type Metrics struct {
	TelemetryProcessedTotal prometheus.Counter
	TelemetryDecodeErrors   prometheus.Counter
	RedisWriteErrors        prometheus.Counter
	E2ELatencySeconds       prometheus.Histogram
	RedisUpdateSeconds      prometheus.Histogram
	DTCAlertsTotal          *prometheus.CounterVec
	CommandsLifecycleTotal  *prometheus.CounterVec
	ConsumerLag             *prometheus.GaugeVec
}

// NewMetrics registers Twin Engine Prometheus metrics.
func NewMetrics() *Metrics {
	return &Metrics{
		TelemetryProcessedTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "autostream_twin_telemetry_processed_total",
			Help: "Total number of vehicle telemetry messages processed by Twin Engine.",
		}),
		TelemetryDecodeErrors: promauto.NewCounter(prometheus.CounterOpts{
			Name: "autostream_twin_telemetry_decode_errors_total",
			Help: "Total number of telemetry Protobuf decode failures.",
		}),
		RedisWriteErrors: promauto.NewCounter(prometheus.CounterOpts{
			Name: "autostream_twin_redis_write_errors_total",
			Help: "Total number of Redis Shadow State write failures.",
		}),
		E2ELatencySeconds: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "autostream_telemetry_e2e_latency_seconds",
			Help:    "End-to-end latency from vehicle telemetry publication timestamp to Redis Shadow State update (RNF-03 target p99 < 0.25s).",
			Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.2, 0.25, 0.5, 1.0, 2.5},
		}),
		RedisUpdateSeconds: promauto.NewHistogram(prometheus.HistogramOpts{
			Name:    "autostream_twin_redis_update_seconds",
			Help:    "Duration of batched Redis Shadow State pipeline updates.",
			Buckets: prometheus.DefBuckets,
		}),
		DTCAlertsTotal: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "autostream_dtc_alerts_total",
			Help: "Total number of OBD-II DTC alerts triaged and emitted to Kafka.",
		}, []string{"severity", "code"}),
		CommandsLifecycleTotal: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "autostream_commands_lifecycle_total",
			Help: "Total number of command lifecycle state transitions processed.",
		}, []string{"status"}),
		ConsumerLag: promauto.NewGaugeVec(prometheus.GaugeOpts{
			Name: "autostream_kafka_consumer_lag",
			Help: "Estimated Kafka consumer lag (high_watermark - last_offset - 1) per topic and partition.",
		}, []string{"service", "topic", "partition"}),
	}
}

// Engine consumes telemetry, command ACKs, and EMQX delivery events from Kafka,
// maintaining Redis Shadow State and emitting triaged DTC alerts.
type Engine struct {
	cfg     Config
	kafka   *kgo.Client
	store   *store.RedisStore
	metrics *Metrics
	logger  *slog.Logger
	tracer  trace.Tracer
}

// NewEngine creates a Digital Twin Engine backed by franz-go and Redis.
func NewEngine(cfg Config, redisStore *store.RedisStore, logger *slog.Logger) (*Engine, error) {
	topics := []string{cfg.TelemetryTopic, cfg.CommandAckTopic, cfg.CommandEventsTopic}
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.KafkaBrokers...),
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.FetchMaxWait(50*time.Millisecond),
		kgo.FetchMinBytes(1),
		kgo.DisableAutoCommit(),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client for twin-engine: %w", err)
	}

	return &Engine{
		cfg:     cfg,
		kafka:   client,
		store:   redisStore,
		metrics: NewMetrics(),
		logger:  logger,
		tracer:  otel.Tracer("autostream/twin-engine"),
	}, nil
}

// Close flushes and closes the Kafka client.
func (e *Engine) Close() {
	if e.kafka != nil {
		e.kafka.Close()
	}
}

// Ping verifies Redis connectivity for readiness checks.
func (e *Engine) Ping(ctx context.Context) error {
	return e.store.Ping(ctx)
}

// Run continuously consumes Kafka batches and updates Shadow State, DTC alerts, and command lifecycles.
func (e *Engine) Run(ctx context.Context) error {
	e.logger.Info("digital twin engine started",
		"brokers", e.cfg.KafkaBrokers,
		"group", e.cfg.ConsumerGroup,
		"telemetry_topic", e.cfg.TelemetryTopic,
		"ack_topic", e.cfg.CommandAckTopic,
		"events_topic", e.cfg.CommandEventsTopic,
		"dtc_alerts_topic", e.cfg.DTCAlertsTopic,
	)

	for {
		fetches := e.kafka.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return ctx.Err()
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fe := range errs {
				e.logger.Warn("kafka fetch error", "topic", fe.Topic, "partition", fe.Partition, "error", fe.Err)
			}
		}

		// Record real-time consumer lag per partition
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) > 0 {
				lastOffset := p.Records[len(p.Records)-1].Offset
				lag := p.HighWatermark - lastOffset - 1
				if lag < 0 {
					lag = 0
				}
				e.metrics.ConsumerLag.WithLabelValues("twin-engine", p.Topic, strconv.FormatInt(int64(p.Partition), 10)).Set(float64(lag))
			}
		})

		telemetryStates := make(map[string]*model.VehicleShadowState)
		var latencies []float64
		var dtcRecords []*kgo.Record

		fetches.EachRecord(func(rec *kgo.Record) {
			switch rec.Topic {
			case e.cfg.TelemetryTopic:
				state, latencySec, alerts := e.handleTelemetryRecord(ctx, rec)
				if state != nil {
					telemetryStates[state.VIN] = state
					latencies = append(latencies, latencySec)
				}
				dtcRecords = append(dtcRecords, alerts...)

			case e.cfg.CommandAckTopic:
				e.handleCommandAckRecord(ctx, rec)

			case e.cfg.CommandEventsTopic:
				e.handleCommandEventRecord(ctx, rec)
			}
		})

		// Batch update Redis Shadow States in a single pipeline (RNF-03)
		if len(telemetryStates) > 0 {
			batch := make([]*model.VehicleShadowState, 0, len(telemetryStates))
			for _, st := range telemetryStates {
				batch = append(batch, st)
			}
			t0 := time.Now()
			if err := e.store.UpsertShadowStateBatch(ctx, batch); err != nil {
				e.metrics.RedisWriteErrors.Inc()
				e.logger.Error("failed to upsert shadow state batch to redis", "count", len(batch), "error", err)
			} else {
				e.metrics.RedisUpdateSeconds.Observe(time.Since(t0).Seconds())
				for _, lat := range latencies {
					e.metrics.E2ELatencySeconds.Observe(lat)
				}
			}
		}

		// Produce any triaged DTC alerts to Kafka `vehicle.alerts.dtc` (RF-10)
		if len(dtcRecords) > 0 {
			results := e.kafka.ProduceSync(ctx, dtcRecords...)
			if err := results.FirstErr(); err != nil {
				e.logger.Error("failed to produce DTC alerts to kafka", "count", len(dtcRecords), "error", err)
			}
		}

		if err := e.kafka.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			e.logger.Warn("failed to commit kafka offsets", "error", err)
		}
	}
}

func (e *Engine) handleTelemetryRecord(ctx context.Context, rec *kgo.Record) (*model.VehicleShadowState, float64, []*kgo.Record) {
	msg, err := codec.DecodeTelemetryPayload(rec.Value)
	if err != nil {
		e.metrics.TelemetryDecodeErrors.Inc()
		e.logger.Warn("failed to decode protobuf telemetry from kafka", "topic", rec.Topic, "offset", rec.Offset, "error", err)
		return nil, 0, nil
	}

	now := time.Now().UTC()
	msgTime := now
	if msg.GetTimestamp() != nil {
		msgTime = msg.GetTimestamp().AsTime().UTC()
	}
	latency := now.Sub(msgTime)
	if latency < 0 {
		latency = 0
	}

	var lat, lon float64
	if loc := msg.GetCurrentLocation(); loc != nil {
		lat = loc.GetLatitude()
		lon = loc.GetLongitude()
	}

	dtcs := msg.GetDtcList()
	if dtcs == nil {
		dtcs = []string{}
	}

	state := &model.VehicleShadowState{
		VIN:              strings.ToUpper(msg.GetVin()),
		Timestamp:        msgTime,
		UpdatedAt:        now,
		SpeedKmh:         msg.GetSpeedKmh(),
		BatterySoC:       msg.GetBatterySocPercent(),
		Latitude:         lat,
		Longitude:        lon,
		DriverDoorLocked: msg.GetDriverDoorLocked(),
		DTCList:          dtcs,
		IngestLatencyMs:  float64(latency.Microseconds()) / 1000.0,
	}
	e.metrics.TelemetryProcessedTotal.Inc()

	if len(dtcs) == 0 {
		return state, latency.Seconds(), nil
	}

	// RF-10: Triage DTCs and emit structured alerts to `vehicle.alerts.dtc`
	trCtx := observability.ExtractKafkaTrace(ctx, rec.Headers)
	trCtx, span := e.tracer.Start(trCtx, "twin.triage_dtc",
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(
			attribute.String("vehicle.vin", state.VIN),
			attribute.Int("dtc.count", len(dtcs)),
		),
	)
	defer span.End()

	traceID := observability.TraceIDFromContext(trCtx)
	alertRecords := make([]*kgo.Record, 0, len(dtcs))
	for _, rawCode := range dtcs {
		def := dtc.Classify(rawCode)
		alert := dtc.Alert{
			AlertID:          uuid.NewString(),
			VIN:              state.VIN,
			DTCCode:          def.Code,
			Severity:         def.Severity,
			Subsystem:        def.Subsystem,
			Description:      def.Description,
			SpeedKmh:         state.SpeedKmh,
			BatterySoC:       state.BatterySoC,
			Latitude:         state.Latitude,
			Longitude:        state.Longitude,
			VehicleTimestamp: state.Timestamp,
			DetectedAt:       now,
			TraceID:          traceID,
		}
		payload, mErr := json.Marshal(alert)
		if mErr != nil {
			continue
		}
		headers := observability.InjectKafkaTrace(trCtx, []kgo.RecordHeader{
			{Key: "dtc_code", Value: []byte(def.Code)},
			{Key: "severity", Value: []byte(def.Severity)},
		})
		alertRecords = append(alertRecords, &kgo.Record{
			Topic:   e.cfg.DTCAlertsTopic,
			Key:     []byte(state.VIN),
			Value:   payload,
			Headers: headers,
		})
		e.metrics.DTCAlertsTotal.WithLabelValues(string(def.Severity), def.Code).Inc()
		observability.LoggerWithTrace(trCtx, e.logger).Warn("DTC fault triaged",
			"vin", state.VIN,
			"dtc_code", def.Code,
			"severity", def.Severity,
			"description", def.Description,
		)
	}
	return state, latency.Seconds(), alertRecords
}

func (e *Engine) handleCommandAckRecord(ctx context.Context, rec *kgo.Record) {
	trCtx := observability.ExtractKafkaTrace(ctx, rec.Headers)
	trCtx, span := e.tracer.Start(trCtx, "twin.process_command_ack",
		trace.WithSpanKind(trace.SpanKindConsumer),
	)
	defer span.End()

	ack, err := codec.DecodeCommandAckPayload(rec.Value)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		e.logger.Warn("failed to decode protobuf command ACK", "error", err)
		return
	}

	vin := strings.ToUpper(ack.GetVin())
	cmdID := ack.GetCommandId()
	span.SetAttributes(
		attribute.String("vehicle.vin", vin),
		attribute.String("command.id", cmdID),
		attribute.String("command.action", ack.GetAction()),
		attribute.String("command.ack_status", ack.GetStatus().String()),
	)

	targetStatus := model.CommandStatusExecuted
	if ack.GetStatus() != autostreamv1.CommandExecutionStatus_COMMAND_EXECUTION_STATUS_EXECUTED {
		targetStatus = model.CommandStatusFailed
	}

	executedAt := time.Now().UTC()
	if ack.GetExecutedAt() != nil {
		executedAt = ack.GetExecutedAt().AsTime().UTC()
	}

	if _, err := e.store.TransitionCommand(trCtx, vin, cmdID, targetStatus, ack.GetMessage(), executedAt); err != nil {
		span.RecordError(err)
		observability.LoggerWithTrace(trCtx, e.logger).Warn("failed to transition command from ACK",
			"vin", vin, "command_id", cmdID, "error", err)
		return
	}

	// Reflect door lock change in Redis Shadow State right away
	actionUpper := strings.ToUpper(ack.GetAction())
	if targetStatus == model.CommandStatusExecuted && (actionUpper == "LOCK_DOORS" || actionUpper == "UNLOCK_DOORS") {
		_ = e.store.UpdateDoorLockIfPresent(trCtx, vin, ack.GetDriverDoorLocked(), executedAt)
	}

	e.metrics.CommandsLifecycleTotal.WithLabelValues(string(targetStatus)).Inc()
	observability.LoggerWithTrace(trCtx, e.logger).Info("command lifecycle updated from vehicle ACK",
		"vin", vin,
		"command_id", cmdID,
		"action", ack.GetAction(),
		"status", targetStatus,
	)
}

func (e *Engine) handleCommandEventRecord(ctx context.Context, rec *kgo.Record) {
	var ev model.CommandDeliveryEvent
	if err := json.Unmarshal(rec.Value, &ev); err != nil {
		e.logger.Debug("ignoring malformed command lifecycle event", "error", err)
		return
	}
	if ev.CommandID == "" {
		return
	}

	vin := strings.ToUpper(strings.TrimSpace(ev.VIN))
	if vin == "" && ev.Topic != "" {
		// Extract VIN from vehicles/{vin}/commands
		parts := strings.Split(ev.Topic, "/")
		if len(parts) >= 2 {
			vin = strings.ToUpper(parts[1])
		}
	}
	if vin == "" {
		return
	}

	trCtx := observability.ExtractTraceparentString(ctx, ev.Traceparent)
	trCtx, span := e.tracer.Start(trCtx, "twin.process_command_broker_event",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("vehicle.vin", vin),
			attribute.String("command.id", ev.CommandID),
			attribute.String("emqx.event", ev.Event),
			attribute.String("emqx.reason", ev.Reason),
		),
	)
	defer span.End()

	at := time.Now().UTC()
	if ev.TimestampMs > 0 {
		at = time.UnixMilli(ev.TimestampMs).UTC()
	}

	switch ev.Event {
	case "message.delivered":
		if _, err := e.store.TransitionCommand(trCtx, vin, ev.CommandID, model.CommandStatusDelivered, "delivered to vehicle over MQTT v5", at); err == nil {
			e.metrics.CommandsLifecycleTotal.WithLabelValues(string(model.CommandStatusDelivered)).Inc()
		}
	case "message.dropped":
		if strings.EqualFold(ev.Reason, "expired") {
			if _, err := e.store.TransitionCommand(trCtx, vin, ev.CommandID, model.CommandStatusExpired, "MQTT v5 message expiry interval (30s) elapsed", at); err == nil {
				e.metrics.CommandsLifecycleTotal.WithLabelValues(string(model.CommandStatusExpired)).Inc()
			}
		}
	}
}
