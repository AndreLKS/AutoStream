package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

type sendCommandHTTPRequest struct {
	CommandID string `json:"command_id"`
	Action    string `json:"action"`
}

// NewHTTPHandler constructs the REST API Gateway HTTP handler (RF-11, RF-12, RF-13, RNF-08).
func NewHTTPHandler(svc *Service, logger *slog.Logger) http.Handler {
	mux := http.NewServeMux()

	mux.Handle("GET /metrics", promhttp.Handler())

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := svc.Ready(r.Context()); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
	})

	mux.HandleFunc("GET /v1/vehicles", instrument(svc.metrics, "GET /v1/vehicles", func(w http.ResponseWriter, r *http.Request) {
		limit := 100
		if q := r.URL.Query().Get("limit"); q != "" {
			if n, err := strconv.Atoi(q); err == nil {
				limit = n
			}
		}
		vins, err := svc.ListVehicles(r.Context(), limit)
		if err != nil {
			logger.Error("failed to list vehicles", "error", err)
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list vehicles"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"count": len(vins),
			"vins":  vins,
		})
	}))

	// RF-11: GET /v1/vehicles/{vin}/state
	mux.HandleFunc("GET /v1/vehicles/{vin}/state", instrument(svc.metrics, "GET /v1/vehicles/{vin}/state", func(w http.ResponseWriter, r *http.Request) {
		t0 := time.Now()
		vin := r.PathValue("vin")
		state, err := svc.GetVehicleState(r.Context(), vin)
		if err != nil {
			switch {
			case errors.Is(err, ErrInvalidVIN):
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			case errors.Is(err, ErrNotFound):
				writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("vehicle %s state not found", vin)})
			default:
				logger.Error("get vehicle state failed", "vin", vin, "error", err)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
			}
			return
		}
		w.Header().Set("X-Response-Time-Ms", fmt.Sprintf("%.3f", float64(time.Since(t0).Microseconds())/1000.0))
		writeJSON(w, http.StatusOK, state)
	}))

	// RF-12: POST /v1/vehicles/{vin}/commands
	mux.HandleFunc("POST /v1/vehicles/{vin}/commands", instrument(svc.metrics, "POST /v1/vehicles/{vin}/commands", func(w http.ResponseWriter, r *http.Request) {
		vin := r.PathValue("vin")
		var req sendCommandHTTPRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON request body"})
			return
		}

		rec, created, err := svc.SendCommand(r.Context(), vin, req.CommandID, req.Action)
		if err != nil {
			switch {
			case errors.Is(err, ErrInvalidVIN), errors.Is(err, ErrInvalidAction):
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			default:
				logger.Error("send vehicle command failed", "vin", vin, "command_id", req.CommandID, "error", err)
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			}
			return
		}

		statusCode := http.StatusAccepted
		if !created {
			// Idempotent replay of existing command_id
			statusCode = http.StatusOK
			w.Header().Set("X-Idempotent-Replay", "true")
		}
		writeJSON(w, statusCode, rec)
	}))

	// RF-13: GET /v1/vehicles/{vin}/commands/{command_id}
	mux.HandleFunc("GET /v1/vehicles/{vin}/commands/{command_id}", instrument(svc.metrics, "GET /v1/vehicles/{vin}/commands/{command_id}", func(w http.ResponseWriter, r *http.Request) {
		vin := r.PathValue("vin")
		commandID := r.PathValue("command_id")
		rec, err := svc.GetCommandStatus(r.Context(), vin, commandID)
		if err != nil {
			switch {
			case errors.Is(err, ErrInvalidVIN):
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			case errors.Is(err, ErrNotFound):
				writeJSON(w, http.StatusNotFound, map[string]string{"error": fmt.Sprintf("command %s not found for vehicle %s", commandID, vin)})
			default:
				logger.Error("get command status failed", "vin", vin, "command_id", commandID, "error", err)
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
			}
			return
		}
		writeJSON(w, http.StatusOK, rec)
	}))

	return otelhttp.NewHandler(mux, "api-gateway")
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func instrument(m *Metrics, route string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		t0 := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next(rec, r)
		m.HTTPRequestsTotal.WithLabelValues(r.Method, route, strconv.Itoa(rec.status)).Inc()
		m.HTTPRequestDuration.WithLabelValues(r.Method, route).Observe(time.Since(t0).Seconds())
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
