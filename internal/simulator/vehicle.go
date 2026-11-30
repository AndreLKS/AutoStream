package simulator

import (
	"context"
	"crypto/tls"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	autostreamv1 "github.com/autostream/autostream/gen/go/autostream/v1"
	"github.com/autostream/autostream/internal/codec"
	"github.com/autostream/autostream/internal/observability"
	"github.com/autostream/autostream/internal/tlsutil"
	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// VehicleSnapshot exposes the live internal TCU state for simulator admin inspection.
type VehicleSnapshot struct {
	VIN              string    `json:"vin"`
	Connected        bool      `json:"connected"`
	InTunnel         bool      `json:"in_tunnel"`
	SpeedKmh         float32   `json:"speed_kmh"`
	BatterySoC       float32   `json:"battery_soc_percent"`
	Latitude         float64   `json:"latitude"`
	Longitude        float64   `json:"longitude"`
	DriverDoorLocked bool      `json:"driver_door_locked"`
	ActiveDTCs       []string  `json:"active_dtcs"`
	LastPublishAt    time.Time `json:"last_publish_at,omitempty"`
}

// AnomalyRequest defines an on-demand fault/anomaly injected into a virtual TCU (RF-03).
type AnomalyRequest struct {
	VIN             string `json:"vin"`
	Type            string `json:"type"` // "dtc" | "clear_dtc" | "low_battery" | "tunnel_drop"
	DTCCode         string `json:"dtc_code,omitempty"`
	DurationSeconds int    `json:"duration_seconds,omitempty"`
}

// VirtualVehicle simulates a single connected vehicle TCU communicating over MQTT v5 + mTLS + Protobuf.
type VirtualVehicle struct {
	vin        string
	brokerURL  *url.URL
	tlsCfg     *tls.Config
	interval   time.Duration
	anomalyPct float64
	metrics    *Metrics
	logger     *slog.Logger
	tracer     trace.Tracer

	mu               sync.RWMutex
	speedKmh         float32
	batterySoC       float32
	latitude         float64
	longitude        float64
	headingRad       float64
	driverDoorLocked bool
	activeDTCs       map[string]time.Time // DTC code -> auto-clear expiry (zero = persistent until cleared)
	lastPublishAt    time.Time
	inTunnel         bool
	tunnelUntil      time.Time

	connected atomic.Bool
	cmMu      sync.RWMutex
	cm        *autopaho.ConnectionManager

	immediatePubCh chan struct{}
	tunnelCh       chan time.Duration
}

// NewVirtualVehicle initializes a virtual TCU with realistic São Paulo metro coordinates and mTLS cert.
func NewVirtualVehicle(
	vin string,
	brokerURL *url.URL,
	certsDir string,
	serverName string,
	interval time.Duration,
	anomalyPct float64,
	metrics *Metrics,
	logger *slog.Logger,
) (*VirtualVehicle, error) {
	caFile := filepath.Join(certsDir, "ca.pem")
	certFile := filepath.Join(certsDir, "vehicles", vin+".pem")
	keyFile := filepath.Join(certsDir, "vehicles", vin+".key")

	tlsCfg, err := tlsutil.NewClientMTLSConfig(caFile, certFile, keyFile, serverName)
	if err != nil {
		return nil, fmt.Errorf("load mTLS config for VIN %s: %w", vin, err)
	}

	// Scatter vehicles across Greater São Paulo metropolitan area
	baseLat := -23.5505 + (rand.Float64()-0.5)*0.25
	baseLon := -46.6333 + (rand.Float64()-0.5)*0.25

	return &VirtualVehicle{
		vin:              vin,
		brokerURL:        brokerURL,
		tlsCfg:           tlsCfg,
		interval:         interval,
		anomalyPct:       anomalyPct,
		metrics:          metrics,
		logger:           logger.With("vin", vin),
		tracer:           otel.Tracer("autostream/fleet-simulator"),
		speedKmh:         float32(20 + rand.Float64()*70),
		batterySoC:       float32(45 + rand.Float64()*50),
		latitude:         baseLat,
		longitude:        baseLon,
		headingRad:       rand.Float64() * 2 * math.Pi,
		driverDoorLocked: rand.IntN(2) == 0,
		activeDTCs:       make(map[string]time.Time),
		immediatePubCh:   make(chan struct{}, 4),
		tunnelCh:         make(chan time.Duration, 2),
	}, nil
}

// Snapshot returns a thread-safe snapshot of the virtual vehicle's current state.
func (v *VirtualVehicle) Snapshot() VehicleSnapshot {
	v.mu.RLock()
	defer v.mu.RUnlock()

	dtcs := make([]string, 0, len(v.activeDTCs))
	for code := range v.activeDTCs {
		dtcs = append(dtcs, code)
	}
	return VehicleSnapshot{
		VIN:              v.vin,
		Connected:        v.connected.Load(),
		InTunnel:         v.inTunnel,
		SpeedKmh:         v.speedKmh,
		BatterySoC:       v.batterySoC,
		Latitude:         v.latitude,
		Longitude:        v.longitude,
		DriverDoorLocked: v.driverDoorLocked,
		ActiveDTCs:       dtcs,
		LastPublishAt:    v.lastPublishAt,
	}
}

// InjectAnomaly applies an on-demand fault/anomaly to this virtual TCU (RF-03).
func (v *VirtualVehicle) InjectAnomaly(req AnomalyRequest) error {
	now := time.Now().UTC()
	switch strings.ToLower(strings.TrimSpace(req.Type)) {
	case "dtc":
		code := strings.ToUpper(strings.TrimSpace(req.DTCCode))
		if code == "" {
			code = "P0300"
		}
		var exp time.Time
		if req.DurationSeconds > 0 {
			exp = now.Add(time.Duration(req.DurationSeconds) * time.Second)
		}
		v.mu.Lock()
		v.activeDTCs[code] = exp
		v.mu.Unlock()
		v.metrics.AnomaliesInjected.WithLabelValues("dtc").Inc()
		v.triggerImmediatePublish()
		return nil

	case "clear_dtc":
		code := strings.ToUpper(strings.TrimSpace(req.DTCCode))
		v.mu.Lock()
		if code == "" {
			clear(v.activeDTCs)
		} else {
			delete(v.activeDTCs, code)
		}
		v.mu.Unlock()
		v.triggerImmediatePublish()
		return nil

	case "low_battery":
		v.mu.Lock()
		v.batterySoC = float32(4.0 + rand.Float64()*5.0) // Critical < 10%
		v.mu.Unlock()
		v.metrics.AnomaliesInjected.WithLabelValues("low_battery").Inc()
		v.triggerImmediatePublish()
		return nil

	case "tunnel_drop":
		dur := time.Duration(req.DurationSeconds) * time.Second
		if dur <= 0 {
			dur = 10 * time.Second
		}
		v.metrics.AnomaliesInjected.WithLabelValues("tunnel_drop").Inc()
		select {
		case v.tunnelCh <- dur:
		default:
		}
		return nil

	default:
		return fmt.Errorf("unsupported anomaly type %q (expected dtc, clear_dtc, low_battery, tunnel_drop)", req.Type)
	}
}

func (v *VirtualVehicle) triggerImmediatePublish() {
	select {
	case v.immediatePubCh <- struct{}{}:
	default:
	}
}

// Run executes the vehicle lifecycle: mTLS MQTT v5 connect, command listener, periodic telemetry,
// tunnel/disconnection simulation, and exponential backoff + jitter reconnection (RNF-05).
func (v *VirtualVehicle) Run(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		tunnelDuration := v.runSession(ctx)
		if ctx.Err() != nil {
			return
		}
		if tunnelDuration > 0 {
			v.mu.Lock()
			v.inTunnel = true
			v.tunnelUntil = time.Now().UTC().Add(tunnelDuration)
			v.mu.Unlock()

			v.logger.Info("simulating cellular signal drop (tunnel)", "duration", tunnelDuration.String())
			timer := time.NewTimer(tunnelDuration)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}

			v.mu.Lock()
			v.inTunnel = false
			v.mu.Unlock()
			v.metrics.ReconnectsTotal.Inc()
		}
	}
}

func (v *VirtualVehicle) runSession(ctx context.Context) time.Duration {
	sessionCtx, cancelSession := context.WithCancel(ctx)
	defer cancelSession()

	cmdTopic := fmt.Sprintf("vehicles/%s/commands", v.vin)
	var reconnectAttempts atomic.Int32

	cliCfg := autopaho.ClientConfig{
		ServerUrls:                    []*url.URL{v.brokerURL},
		TlsCfg:                        v.tlsCfg,
		KeepAlive:                     30,
		CleanStartOnInitialConnection: false,
		SessionExpiryInterval:         300,
		ReconnectBackoff: func(attempt int) time.Duration {
			reconnectAttempts.Add(1)
			v.metrics.ReconnectsTotal.Inc()
			return ExponentialBackoffWithJitter(attempt, 500*time.Millisecond, 30*time.Second)
		},
		OnConnectionUp: func(cm *autopaho.ConnectionManager, _ *paho.Connack) {
			if !v.connected.Swap(true) {
				v.metrics.VehiclesConnected.Inc()
			}
			reconnectAttempts.Store(0)

			subCtx, cancel := context.WithTimeout(sessionCtx, 5*time.Second)
			defer cancel()
			if _, err := cm.Subscribe(subCtx, &paho.Subscribe{
				Subscriptions: []paho.SubscribeOptions{
					{Topic: cmdTopic, QoS: 1},
				},
			}); err != nil {
				v.logger.Warn("failed to subscribe to command topic", "topic", cmdTopic, "error", err)
			}
		},
		OnConnectionDown: func() bool {
			if v.connected.Swap(false) {
				v.metrics.VehiclesConnected.Dec()
			}
			return true
		},
		OnConnectError: func(err error) {
			v.metrics.ConnectErrorsTotal.Inc()
			v.logger.Debug("mqtt mTLS connect error", "error", err)
		},
		ClientConfig: paho.ClientConfig{
			ClientID: v.vin,
			OnPublishReceived: []func(paho.PublishReceived) (bool, error){
				func(pr paho.PublishReceived) (bool, error) {
					go v.handleIncomingCommand(sessionCtx, pr.Packet)
					return true, nil
				},
			},
		},
	}

	cm, err := autopaho.NewConnection(sessionCtx, cliCfg)
	if err != nil {
		v.logger.Error("failed to initialize autopaho connection", "error", err)
		time.Sleep(ExponentialBackoffWithJitter(1, 500*time.Millisecond, 10*time.Second))
		return 0
	}
	v.cmMu.Lock()
	v.cm = cm
	v.cmMu.Unlock()

	defer func() {
		disconnectCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = cm.Disconnect(disconnectCtx)
		cancel()
		if v.connected.Swap(false) {
			v.metrics.VehiclesConnected.Dec()
		}
	}()

	// Initial small jitter so all 500 vehicles do not publish on the exact same millisecond
	initialJitter := time.Duration(rand.Int64N(int64(v.interval)))
	select {
	case <-sessionCtx.Done():
		return 0
	case <-time.After(initialJitter):
	}

	ticker := time.NewTicker(v.interval)
	defer ticker.Stop()

	for {
		select {
		case <-sessionCtx.Done():
			return 0
		case tunnelDur := <-v.tunnelCh:
			return tunnelDur
		case <-v.immediatePubCh:
			if v.connected.Load() {
				v.publishTelemetry(sessionCtx, cm, false)
			}
		case <-ticker.C:
			if !v.connected.Load() {
				continue
			}
			// Optional random anomaly injection (RF-03)
			if v.anomalyPct > 0 && rand.Float64() < v.anomalyPct {
				if dropDur := v.injectRandomAnomaly(); dropDur > 0 {
					return dropDur
				}
			}
			v.publishTelemetry(sessionCtx, cm, true)
		}
	}
}

func (v *VirtualVehicle) injectRandomAnomaly() time.Duration {
	switch rand.IntN(3) {
	case 0:
		// Tunnel drop for 5-12 seconds
		v.metrics.AnomaliesInjected.WithLabelValues("tunnel_drop").Inc()
		return time.Duration(5+rand.IntN(8)) * time.Second
	case 1:
		// Critical battery < 10%
		v.mu.Lock()
		v.batterySoC = float32(3.0 + rand.Float64()*6.5)
		v.mu.Unlock()
		v.metrics.AnomaliesInjected.WithLabelValues("low_battery").Inc()
		return 0
	default:
		// Emit transient OBD-II DTC fault for 20s
		codes := []string{"P0300", "P0562", "P0A80", "P0420", "P0171"}
		picked := codes[rand.IntN(len(codes))]
		v.mu.Lock()
		v.activeDTCs[picked] = time.Now().UTC().Add(20 * time.Second)
		v.mu.Unlock()
		v.metrics.AnomaliesInjected.WithLabelValues("dtc").Inc()
		return 0
	}
}

func (v *VirtualVehicle) stepKinematicsAndBuildTelemetry(advance bool) *autostreamv1.VehicleTelemetry {
	v.mu.Lock()
	defer v.mu.Unlock()

	now := time.Now().UTC()
	if advance {
		// Smooth acceleration/deceleration between 0 and 130 km/h
		deltaSpeed := float32((rand.Float64() - 0.48) * 8.0)
		v.speedKmh += deltaSpeed
		if v.speedKmh < 0 {
			v.speedKmh = 0
		}
		if v.speedKmh > 130 {
			v.speedKmh = 130
		}

		// Slight heading drift and GPS advance
		v.headingRad += (rand.Float64() - 0.5) * 0.25
		distKm := float64(v.speedKmh) * (v.interval.Hours())
		dLat := (distKm / 111.32) * math.Cos(v.headingRad)
		dLon := (distKm / (111.32 * math.Cos(v.latitude*math.Pi/180.0))) * math.Sin(v.headingRad)
		v.latitude += dLat
		v.longitude += dLon

		// Keep simulated fleet within Greater São Paulo bounding box
		if v.latitude < -23.85 || v.latitude > -23.30 || v.longitude < -46.90 || v.longitude > -46.30 {
			v.headingRad += math.Pi
		}

		// Realistic EV battery discharge (~0.015% per km + idle load)
		drain := float32(distKm*0.25 + 0.002)
		v.batterySoC -= drain
		if v.batterySoC < 2.0 {
			// Simulated fast-charge cycle reset
			v.batterySoC = 92.0
		}
	}

	// Prune expired transient DTCs
	dtcs := make([]string, 0, len(v.activeDTCs))
	for code, exp := range v.activeDTCs {
		if !exp.IsZero() && now.After(exp) {
			delete(v.activeDTCs, code)
			continue
		}
		dtcs = append(dtcs, code)
	}
	v.lastPublishAt = now

	return &autostreamv1.VehicleTelemetry{
		Vin:               v.vin,
		Timestamp:         timestamppb.New(now),
		SpeedKmh:          v.speedKmh,
		BatterySocPercent: v.batterySoC,
		CurrentLocation: &autostreamv1.Location{
			Latitude:  v.latitude,
			Longitude: v.longitude,
		},
		DriverDoorLocked: v.driverDoorLocked,
		DtcList:          dtcs,
	}
}

func (v *VirtualVehicle) publishTelemetry(ctx context.Context, cm *autopaho.ConnectionManager, advance bool) {
	msg := v.stepKinematicsAndBuildTelemetry(advance)
	payload, err := codec.MarshalTelemetry(msg)
	if err != nil {
		v.metrics.TelemetryErrorsTotal.Inc()
		return
	}

	topic := fmt.Sprintf("vehicles/%s/telemetry", v.vin)
	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	// Sample lightweight telemetry spans when DTCs are present or at 1% to avoid trace flooding at 500 vehicles
	var userProps paho.UserProperties
	var span trace.Span
	if len(msg.DtcList) > 0 || rand.IntN(100) == 0 {
		pubCtx, span = v.tracer.Start(pubCtx, "tcu.publish_telemetry",
			trace.WithSpanKind(trace.SpanKindProducer),
			trace.WithAttributes(
				attribute.String("vehicle.vin", v.vin),
				attribute.Float64("vehicle.speed_kmh", float64(msg.SpeedKmh)),
				attribute.Int("vehicle.dtc_count", len(msg.DtcList)),
			),
		)
		userProps = observability.InjectMQTTTrace(pubCtx, userProps)
		defer span.End()
	}

	_, err = cm.Publish(pubCtx, &paho.Publish{
		Topic:   topic,
		QoS:     1,
		Payload: payload,
		Properties: &paho.PublishProperties{
			ContentType: "application/x-protobuf",
			User:        userProps,
		},
	})
	if err != nil {
		v.metrics.TelemetryErrorsTotal.Inc()
		if span != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		}
		v.logger.Debug("telemetry publish failed", "error", err)
		return
	}
	v.metrics.TelemetryPublishedTotal.Inc()
}

func (v *VirtualVehicle) handleIncomingCommand(ctx context.Context, pkt *paho.Publish) {
	// Extract OpenTelemetry context propagated from API Gateway -> EMQX -> Vehicle (RNF-08)
	var props paho.UserProperties
	if pkt.Properties != nil {
		props = pkt.Properties.User
	}
	cmdCtx := observability.ExtractMQTTTrace(ctx, props)
	cmdCtx, span := v.tracer.Start(cmdCtx, "tcu.execute_command",
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attribute.String("vehicle.vin", v.vin)),
	)
	defer span.End()

	cmd, err := codec.UnmarshalCommand(pkt.Payload)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		observability.LoggerWithTrace(cmdCtx, v.logger).Warn("failed to decode protobuf vehicle command", "error", err)
		return
	}

	span.SetAttributes(
		attribute.String("command.id", cmd.GetCommandId()),
		attribute.String("command.action", cmd.GetAction()),
	)

	status := autostreamv1.CommandExecutionStatus_COMMAND_EXECUTION_STATUS_EXECUTED
	msg := "command executed by virtual TCU"

	v.mu.Lock()
	switch strings.ToUpper(strings.TrimSpace(cmd.GetAction())) {
	case "LOCK_DOORS":
		v.driverDoorLocked = true
		msg = "driver door locked"
	case "UNLOCK_DOORS":
		v.driverDoorLocked = false
		msg = "driver door unlocked"
	case "HONK_HORN":
		msg = "horn activated"
	case "FLASH_LIGHTS":
		msg = "hazard lights flashed"
	default:
		status = autostreamv1.CommandExecutionStatus_COMMAND_EXECUTION_STATUS_REJECTED
		msg = fmt.Sprintf("unsupported action: %s", cmd.GetAction())
	}
	doorLocked := v.driverDoorLocked
	v.mu.Unlock()

	v.metrics.CommandsExecutedTotal.WithLabelValues(cmd.GetAction(), status.String()).Inc()
	observability.LoggerWithTrace(cmdCtx, v.logger).Info("executed remote vehicle command",
		"command_id", cmd.GetCommandId(),
		"action", cmd.GetAction(),
		"status", status.String(),
		"driver_door_locked", doorLocked,
	)

	// Publish binary Protobuf ACK back to cloud (RF-04, RNF-02)
	ack := &autostreamv1.VehicleCommandAck{
		CommandId:        cmd.GetCommandId(),
		Vin:              v.vin,
		Action:           cmd.GetAction(),
		Status:           status,
		Message:          msg,
		DriverDoorLocked: doorLocked,
		ExecutedAt:       timestamppb.Now(),
	}
	ackPayload, err := codec.MarshalCommandAck(ack)
	if err != nil {
		span.RecordError(err)
		return
	}

	ackProps := observability.InjectMQTTTrace(cmdCtx, paho.UserProperties{
		{Key: "command_id", Value: cmd.GetCommandId()},
	})

	v.cmMu.RLock()
	cm := v.cm
	v.cmMu.RUnlock()
	if cm != nil {
		pubCtx, cancel := context.WithTimeout(cmdCtx, 5*time.Second)
		defer cancel()
		ackTopic := fmt.Sprintf("vehicles/%s/acks", v.vin)
		if _, err := cm.Publish(pubCtx, &paho.Publish{
			Topic:   ackTopic,
			QoS:     1,
			Payload: ackPayload,
			Properties: &paho.PublishProperties{
				ContentType: "application/x-protobuf",
				User:        ackProps,
			},
		}); err != nil {
			span.RecordError(err)
			observability.LoggerWithTrace(cmdCtx, v.logger).Error("failed to publish command ACK", "command_id", cmd.GetCommandId(), "error", err)
		}
	}

	// Immediately trigger a telemetry cycle so Shadow State reflects updated vehicle signals right away
	v.triggerImmediatePublish()
}
