package simulator

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/autostream/autostream/internal/pki"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics holds Prometheus telemetry for the Virtual TCU Fleet Simulator.
type Metrics struct {
	VehiclesConnected       prometheus.Gauge
	TelemetryPublishedTotal prometheus.Counter
	TelemetryErrorsTotal    prometheus.Counter
	ConnectErrorsTotal      prometheus.Counter
	ReconnectsTotal         prometheus.Counter
	CommandsExecutedTotal   *prometheus.CounterVec
	AnomaliesInjected       *prometheus.CounterVec
}

// NewMetrics registers fleet simulator metrics with the default Prometheus registry.
func NewMetrics() *Metrics {
	return &Metrics{
		VehiclesConnected: promauto.NewGauge(prometheus.GaugeOpts{
			Name: "autostream_sim_vehicles_connected",
			Help: "Number of virtual vehicles currently connected to EMQX via mTLS.",
		}),
		TelemetryPublishedTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "autostream_sim_telemetry_published_total",
			Help: "Total number of Protobuf telemetry messages published by the fleet.",
		}),
		TelemetryErrorsTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "autostream_sim_telemetry_errors_total",
			Help: "Total number of telemetry publish failures.",
		}),
		ConnectErrorsTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "autostream_sim_connect_errors_total",
			Help: "Total number of MQTT mTLS connection errors.",
		}),
		ReconnectsTotal: promauto.NewCounter(prometheus.CounterOpts{
			Name: "autostream_sim_reconnects_total",
			Help: "Total number of TCU reconnection attempts.",
		}),
		CommandsExecutedTotal: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "autostream_sim_commands_executed_total",
			Help: "Total number of remote commands processed by virtual vehicles.",
		}, []string{"action", "status"}),
		AnomaliesInjected: promauto.NewCounterVec(prometheus.CounterOpts{
			Name: "autostream_sim_anomalies_injected_total",
			Help: "Total number of anomalies injected into virtual vehicles.",
		}, []string{"type"}),
	}
}

// FleetConfig configures the Virtual TCU Fleet Simulator.
type FleetConfig struct {
	BrokerURL          string
	ServerName         string
	CertsDir           string
	VehicleCount       int
	TelemetryInterval  time.Duration
	StartupRamp        time.Duration
	AnomalyProbability float64
}

// Fleet manages N concurrent VirtualVehicle instances and exposes an admin control HTTP API.
type Fleet struct {
	cfg      FleetConfig
	metrics  *Metrics
	logger   *slog.Logger
	vehicles map[string]*VirtualVehicle
	vins     []string
}

// NewFleet loads the PKI manifest and constructs VirtualVehicle instances for up to VehicleCount VINs.
func NewFleet(cfg FleetConfig, logger *slog.Logger) (*Fleet, error) {
	u, err := url.Parse(cfg.BrokerURL)
	if err != nil {
		return nil, fmt.Errorf("invalid broker URL %q: %w", cfg.BrokerURL, err)
	}

	manifestPath := filepath.Join(cfg.CertsDir, "vehicles", "manifest.json")
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, fmt.Errorf("read vehicle certificate manifest %q (run scripts/gen-certs first): %w", manifestPath, err)
	}
	var manifest pki.Manifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		return nil, fmt.Errorf("parse manifest %q: %w", manifestPath, err)
	}
	if len(manifest.VINs) == 0 {
		return nil, fmt.Errorf("manifest %q contains zero VINs", manifestPath)
	}

	count := cfg.VehicleCount
	if count <= 0 || count > len(manifest.VINs) {
		count = len(manifest.VINs)
	}
	vins := manifest.VINs[:count]

	metrics := NewMetrics()
	vehicles := make(map[string]*VirtualVehicle, len(vins))
	for _, vin := range vins {
		v, err := NewVirtualVehicle(
			vin,
			u,
			cfg.CertsDir,
			cfg.ServerName,
			cfg.TelemetryInterval,
			cfg.AnomalyProbability,
			metrics,
			logger,
		)
		if err != nil {
			return nil, err
		}
		vehicles[vin] = v
	}

	return &Fleet{
		cfg:      cfg,
		metrics:  metrics,
		logger:   logger,
		vehicles: vehicles,
		vins:     vins,
	}, nil
}

// Run starts all virtual vehicles with controlled ramp-up and waits until ctx is cancelled.
func (f *Fleet) Run(ctx context.Context) {
	var wg sync.WaitGroup
	perVehicleDelay := time.Duration(0)
	if len(f.vins) > 1 && f.cfg.StartupRamp > 0 {
		perVehicleDelay = f.cfg.StartupRamp / time.Duration(len(f.vins))
	}

	f.logger.Info("starting virtual TCU fleet",
		"vehicle_count", len(f.vins),
		"broker", f.cfg.BrokerURL,
		"interval", f.cfg.TelemetryInterval.String(),
		"startup_ramp", f.cfg.StartupRamp.String(),
	)

	for i, vin := range f.vins {
		if ctx.Err() != nil {
			break
		}
		v := f.vehicles[vin]
		wg.Add(1)
		go func(vehicle *VirtualVehicle) {
			defer wg.Done()
			vehicle.Run(ctx)
		}(v)

		if perVehicleDelay > 0 && i < len(f.vins)-1 {
			select {
			case <-ctx.Done():
				break
			case <-time.After(perVehicleDelay):
			}
		}
	}

	wg.Wait()
	f.logger.Info("virtual TCU fleet stopped")
}

// ConnectedCount returns the number of virtual vehicles currently connected to EMQX.
func (f *Fleet) ConnectedCount() int {
	n := 0
	for _, v := range f.vehicles {
		if v.connected.Load() {
			n++
		}
	}
	return n
}

// RegisterAdminRoutes exposes on-demand anomaly injection and fleet inspection endpoints (RF-03).
func (f *Fleet) RegisterAdminRoutes(mux *http.ServeMux) {
	mux.HandleFunc("/admin/anomalies", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req AnomalyRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json payload"})
			return
		}
		vin := strings.ToUpper(strings.TrimSpace(req.VIN))
		v, ok := f.vehicles[vin]
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("vehicle %s not found in simulator", vin)})
			return
		}
		if err := v.InjectAnomaly(req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusAccepted, map[string]any{
			"status":  "injected",
			"vin":     vin,
			"type":    req.Type,
			"vehicle": v.Snapshot(),
		})
	})

	mux.HandleFunc("/admin/vehicles", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		connected := f.ConnectedCount()
		sample := f.vins
		if len(sample) > 20 {
			sample = sample[:20]
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"total_vehicles":     len(f.vins),
			"connected_vehicles": connected,
			"sample_vins":        sample,
		})
	})

	mux.HandleFunc("/admin/vehicles/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		vin := strings.ToUpper(strings.TrimPrefix(r.URL.Path, "/admin/vehicles/"))
		v, ok := f.vehicles[vin]
		if !ok {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "vehicle not found"})
			return
		}
		snap := v.Snapshot()
		sort.Strings(snap.ActiveDTCs)
		writeJSON(w, http.StatusOK, snap)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
