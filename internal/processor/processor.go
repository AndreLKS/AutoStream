package processor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/autostream/autostream/internal/codec"
	"github.com/autostream/autostream/internal/dtc"
	"github.com/autostream/autostream/internal/tsdb"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Config configures the TimescaleDB Telemetry & DTC Batch Processor (RF-09).
type Config struct {
	KafkaBrokers   []string
	ConsumerGroup  string
	TelemetryTopic string
	DTCAlertsTopic string
	BatchSize      int
	FlushInterval  time.Duration
}

// Metrics holds Prometheus metrics for the TimescaleDB processor.
type Metrics struct {
	RowsWrittenTotal *prometheus.CounterVec
	WriteErrorsTotal *prometheus.CounterVec
	BatchDuration    *prometheus.HistogramVec
	DecodeErrors     prometheus.Counter
	ConsumerLag      *prometheus.GaugeVec
}

// NewMetrics registers TimescaleDB processor metrics.
func NewMetrics() *Metrics {
	return &Metrics{
		RowsWrittenTotal: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "autostream_tsdb_rows_written_total",
			Help: "Total rows persisted to TimescaleDB hypertables via binary COPY.",
		}, []string{"table"}),
		WriteErrorsTotal: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "autostream_tsdb_write_errors_total",
			Help: "Total batch insert failures to TimescaleDB.",
		}, []string{"table"}),
		BatchDuration: promauto.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "autostream_tsdb_batch_duration_seconds",
			Help:    "Duration of TimescaleDB CopyFrom batch insertions.",
			Buckets: prometheus.DefBuckets,
		}, []string{"table"}),
		DecodeErrors: promauto.NewCounter(prometheus.CounterOpts{
			Name: "autostream_processor_decode_errors_total",
			Help: "Total decode failures in telemetry-processor.",
		}),
		ConsumerLag: promauto.NewGaugeVec(prometheus.GaugeOpts{
			Name: "autostream_kafka_consumer_lag",
			Help: "Estimated Kafka consumer lag per topic and partition.",
		}, []string{"service", "topic", "partition"}),
	}
}

// Processor reads raw Protobuf telemetry and DTC alerts from Kafka and performs
// periodic/size-based batch inserts into TimescaleDB hypertables.
type Processor struct {
	cfg     Config
	kafka   *kgo.Client
	writer  *tsdb.Writer
	metrics *Metrics
	logger  *slog.Logger
}

// NewProcessor initializes a TimescaleDB batch consumer.
func NewProcessor(cfg Config, writer *tsdb.Writer, logger *slog.Logger) (*Processor, error) {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 500
	}
	if cfg.FlushInterval <= 0 {
		cfg.FlushInterval = time.Second
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.KafkaBrokers...),
		kgo.ConsumerGroup(cfg.ConsumerGroup),
		kgo.ConsumeTopics(cfg.TelemetryTopic, cfg.DTCAlertsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		kgo.FetchMaxWait(200*time.Millisecond),
		kgo.DisableAutoCommit(),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client for telemetry-processor: %w", err)
	}

	return &Processor{
		cfg:     cfg,
		kafka:   client,
		writer:  writer,
		metrics: NewMetrics(),
		logger:  logger,
	}, nil
}

// Close closes the Kafka client.
func (p *Processor) Close() {
	if p.kafka != nil {
		p.kafka.Close()
	}
}

// Ping verifies TimescaleDB connectivity for readiness probes.
func (p *Processor) Ping(ctx context.Context) error {
	return p.writer.Ping(ctx)
}

// Run polls Kafka, buffers rows, and flushes batches to TimescaleDB.
func (p *Processor) Run(ctx context.Context) error {
	p.logger.Info("telemetry & DTC processor started",
		"brokers", p.cfg.KafkaBrokers,
		"group", p.cfg.ConsumerGroup,
		"batch_size", p.cfg.BatchSize,
		"flush_interval", p.cfg.FlushInterval.String(),
	)

	telemetryBuf := make([]tsdb.TelemetryRow, 0, p.cfg.BatchSize)
	alertBuf := make([]dtc.Alert, 0, 64)
	lastFlush := time.Now()

	flush := func(flushCtx context.Context) {
		committed := true

		if len(telemetryBuf) > 0 {
			t0 := time.Now()
			n, err := p.writer.InsertTelemetryBatch(flushCtx, telemetryBuf)
			if err != nil {
				committed = false
				p.metrics.WriteErrorsTotal.WithLabelValues("vehicle_telemetry").Inc()
				p.logger.Error("failed to insert telemetry batch into timescaledb", "rows", len(telemetryBuf), "error", err)
			} else {
				p.metrics.BatchDuration.WithLabelValues("vehicle_telemetry").Observe(time.Since(t0).Seconds())
				p.metrics.RowsWrittenTotal.WithLabelValues("vehicle_telemetry").Add(float64(n))
				telemetryBuf = telemetryBuf[:0]
			}
		}

		if len(alertBuf) > 0 {
			t0 := time.Now()
			n, err := p.writer.InsertDTCAlertBatch(flushCtx, alertBuf)
			if err != nil {
				committed = false
				p.metrics.WriteErrorsTotal.WithLabelValues("vehicle_dtc_alerts").Inc()
				p.logger.Error("failed to insert DTC alert batch into timescaledb", "rows", len(alertBuf), "error", err)
			} else {
				p.metrics.BatchDuration.WithLabelValues("vehicle_dtc_alerts").Observe(time.Since(t0).Seconds())
				p.metrics.RowsWrittenTotal.WithLabelValues("vehicle_dtc_alerts").Add(float64(n))
				alertBuf = alertBuf[:0]
			}
		}

		if committed {
			if err := p.kafka.CommitUncommittedOffsets(flushCtx); err != nil && flushCtx.Err() == nil {
				p.logger.Warn("failed to commit offsets after TSDB flush", "error", err)
			}
		}
		lastFlush = time.Now()
	}

	for {
		pollCtx, cancel := context.WithTimeout(ctx, p.cfg.FlushInterval)
		fetches := p.kafka.PollFetches(pollCtx)
		cancel()

		if fetches.IsClientClosed() || ctx.Err() != nil {
			// Final flush on graceful shutdown
			shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
			flush(shutCtx)
			shutCancel()
			return ctx.Err()
		}

		fetches.EachPartition(func(part kgo.FetchTopicPartition) {
			if len(part.Records) > 0 {
				lastOffset := part.Records[len(part.Records)-1].Offset
				lag := part.HighWatermark - lastOffset - 1
				if lag < 0 {
					lag = 0
				}
				p.metrics.ConsumerLag.WithLabelValues("telemetry-processor", part.Topic, strconv.FormatInt(int64(part.Partition), 10)).Set(float64(lag))
			}
		})

		fetches.EachRecord(func(rec *kgo.Record) {
			switch rec.Topic {
			case p.cfg.TelemetryTopic:
				msg, err := codec.DecodeTelemetryPayload(rec.Value)
				if err != nil {
					p.metrics.DecodeErrors.Inc()
					return
				}
				now := time.Now().UTC()
				ts := now
				if msg.GetTimestamp() != nil {
					ts = msg.GetTimestamp().AsTime().UTC()
				}
				latMs := float64(max(now.Sub(ts), 0).Microseconds()) / 1000.0
				var lat, lon float64
				if loc := msg.GetCurrentLocation(); loc != nil {
					lat = loc.GetLatitude()
					lon = loc.GetLongitude()
				}
				telemetryBuf = append(telemetryBuf, tsdb.TelemetryRow{
					Time:             ts,
					VIN:              strings.ToUpper(msg.GetVin()),
					SpeedKmh:         msg.GetSpeedKmh(),
					BatterySoC:       msg.GetBatterySocPercent(),
					Latitude:         lat,
					Longitude:        lon,
					DriverDoorLocked: msg.GetDriverDoorLocked(),
					DTCList:          msg.GetDtcList(),
					IngestLatencyMs:  latMs,
				})

			case p.cfg.DTCAlertsTopic:
				var alert dtc.Alert
				if err := json.Unmarshal(rec.Value, &alert); err != nil {
					p.metrics.DecodeErrors.Inc()
					return
				}
				alertBuf = append(alertBuf, alert)
			}
		})

		if len(telemetryBuf) >= p.cfg.BatchSize || len(alertBuf) >= 64 || time.Since(lastFlush) >= p.cfg.FlushInterval {
			flush(ctx)
		}
	}
}
