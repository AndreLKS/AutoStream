package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	autostreamv1 "github.com/autostream/autostream/gen/go/autostream/v1"
	"github.com/autostream/autostream/internal/model"
	"github.com/autostream/autostream/internal/store"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type fakePublisher struct {
	mu        sync.Mutex
	published []*autostreamv1.VehicleCommand
	ttls      []uint32
}

func (f *fakePublisher) PublishCommand(_ context.Context, cmd *autostreamv1.VehicleCommand, ttlSeconds uint32) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published = append(f.published, cmd)
	f.ttls = append(f.ttls, ttlSeconds)
	return nil
}

func (f *fakePublisher) IsConnected() bool            { return true }
func (f *fakePublisher) Close(_ context.Context) error { return nil }

func newTestGateway(t *testing.T) (*Service, *store.RedisStore, *fakePublisher) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	st := store.NewRedisStore(rdb)
	pub := &fakePublisher{}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	reg := prometheus.NewRegistry()
	metrics := &Metrics{
		HTTPRequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "test_http_req_total"}, []string{"method", "route", "status"}),
		HTTPRequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "test_http_req_dur"}, []string{"method", "route"}),
		CommandsDispatched: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "test_cmd_dispatched"}, []string{"action", "outcome"}),
		CommandIdempotent: prometheus.NewCounter(prometheus.CounterOpts{Name: "test_cmd_idem"}),
	}
	reg.MustRegister(metrics.HTTPRequestsTotal, metrics.HTTPRequestDuration, metrics.CommandsDispatched, metrics.CommandIdempotent)

	svc := NewService(st, pub, 30*time.Second, metrics, logger)
	return svc, st, pub
}

func TestRESTAndGRPCGatewayLifecycle(t *testing.T) {
	svc, st, pub := newTestGateway(t)
	ctx := context.Background()
	vin := "1ATSM2026EV000001"

	// Seed Shadow State
	if err := st.UpsertShadowState(ctx, &model.VehicleShadowState{
		VIN:              vin,
		Timestamp:        time.Now().UTC(),
		UpdatedAt:        time.Now().UTC(),
		SpeedKmh:         55.0,
		BatterySoC:       78.5,
		Latitude:         -23.55,
		Longitude:        -46.63,
		DriverDoorLocked: false,
		DTCList:          []string{},
		IngestLatencyMs:  12.4,
	}); err != nil {
		t.Fatalf("seed shadow state: %v", err)
	}

	handler := NewHTTPHandler(svc, slog.New(slog.NewTextHandler(io.Discard, nil)))

	// 1. GET /v1/vehicles/{vin}/state
	req := httptest.NewRequest(http.MethodGet, "/v1/vehicles/"+vin+"/state", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
	}
	var state model.VehicleShadowState
	if err := json.Unmarshal(rec.Body.Bytes(), &state); err != nil {
		t.Fatalf("unmarshal state: %v", err)
	}
	if state.VIN != vin || state.SpeedKmh != 55.0 {
		t.Fatalf("unexpected state: %+v", state)
	}

	// 2. POST /v1/vehicles/{vin}/commands (first call -> 202 Accepted, TTL=30s)
	body := []byte(`{"command_id":"cmd-lock-99","action":"LOCK_DOORS"}`)
	postReq := httptest.NewRequest(http.MethodPost, "/v1/vehicles/"+vin+"/commands", bytes.NewReader(body))
	postRec := httptest.NewRecorder()
	handler.ServeHTTP(postRec, postReq)
	if postRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d: %s", postRec.Code, postRec.Body.String())
	}
	if len(pub.published) != 1 || pub.ttls[0] != 30 {
		t.Fatalf("expected 1 published MQTT command with TTL 30s, got count=%d ttls=%v", len(pub.published), pub.ttls)
	}

	// 3. Idempotent replay -> 200 OK, no duplicate MQTT publish
	replayReq := httptest.NewRequest(http.MethodPost, "/v1/vehicles/"+vin+"/commands", bytes.NewReader(body))
	replayRec := httptest.NewRecorder()
	handler.ServeHTTP(replayRec, replayReq)
	if replayRec.Code != http.StatusOK || replayRec.Header().Get("X-Idempotent-Replay") != "true" {
		t.Fatalf("expected idempotent 200 replay, got %d header=%q", replayRec.Code, replayRec.Header().Get("X-Idempotent-Replay"))
	}
	if len(pub.published) != 1 {
		t.Fatalf("idempotent replay must not double-publish, got %d publishes", len(pub.published))
	}

	// 4. Simulate vehicle execution ACK in store and query via gRPC
	if _, err := st.TransitionCommand(ctx, vin, "cmd-lock-99", model.CommandStatusExecuted, "driver door locked", time.Now().UTC()); err != nil {
		t.Fatalf("transition to executed: %v", err)
	}

	lis := bufconn.Listen(1024 * 1024)
	grpcSrv := NewGRPCServer(svc)
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("grpc dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	client := autostreamv1.NewVehicleGatewayServiceClient(conn)
	cmdResp, err := client.GetCommandStatus(ctx, &autostreamv1.GetCommandStatusRequest{
		Vin:       vin,
		CommandId: "cmd-lock-99",
	})
	if err != nil {
		t.Fatalf("gRPC GetCommandStatus: %v", err)
	}
	if cmdResp.GetStatus() != "EXECUTED" {
		t.Fatalf("expected gRPC command status EXECUTED, got %s", cmdResp.GetStatus())
	}
}
