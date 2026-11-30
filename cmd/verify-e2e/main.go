package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"time"

	autostreamv1 "github.com/autostream/autostream/gen/go/autostream/v1"
	"github.com/autostream/autostream/internal/codec"
	"github.com/autostream/autostream/internal/dtc"
	"github.com/autostream/autostream/internal/model"
	"github.com/autostream/autostream/internal/pki"
	"github.com/autostream/autostream/internal/tlsutil"
	"github.com/eclipse/paho.golang/paho"
	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func main() {
	mqttAddr := flag.String("mqtt", "127.0.0.1:8883", "EMQX TLS 1.3 mTLS host:port")
	tlsServerName := flag.String("tls-name", "localhost", "TLS ServerName for EMQX certificate verification")
	certsDir := flag.String("certs", "certs", "Directory containing generated PKI")
	gatewayURL := flag.String("gateway", "http://127.0.0.1:8080", "API Gateway REST base URL")
	simURL := flag.String("simulator", "http://127.0.0.1:8081", "Fleet Simulator admin URL")
	kafkaBroker := flag.String("kafka", "127.0.0.1:19092", "External Kafka bootstrap broker")
	minVehicles := flag.Int("min-vehicles", 500, "Minimum connected virtual vehicles expected (RF-01)")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	manifest := mustLoadManifest(*certsDir)
	vinA := manifest.VINs[0]
	vinB := manifest.VINs[1]

	fmt.Println("=== AutoStream Acceptance Criteria Verifier (Sprints 1-3) ===")

	// Sprint 1 Check 1: Connection WITHOUT client certificate MUST be rejected by EMQX TLS 1.3 mTLS
	mustPass("Sprint 1 [RNF-01]: Reject connection without client certificate", func() error {
		return verifyNoClientCertRejected(*mqttAddr, *certsDir, *tlsServerName)
	})

	// Sprint 1 Check 2: Connection WITH untrusted rogue certificate MUST be rejected
	mustPass("Sprint 1 [RNF-01]: Reject connection with untrusted rogue certificate", func() error {
		return verifyRogueCertRejected(*mqttAddr, *certsDir, *tlsServerName)
	})

	// Sprint 1 Check 3: VIN Spoofing (CN=VIN_A publishing to vehicles/VIN_B/telemetry) MUST be denied by ACL
	mustPass("Sprint 1 [RF-06]: Block VIN spoofing (CN="+vinA+" -> "+vinB+")", func() error {
		return verifyVINSpoofingBlocked(ctx, *mqttAddr, *certsDir, *tlsServerName, vinA, vinB)
	})

	// Sprint 1 Check 4: Verify fleet scale (>= minVehicles connected)
	mustPass(fmt.Sprintf("Sprint 1 [RF-01]: Fleet simulator connected >= %d vehicles", *minVehicles), func() error {
		return verifyFleetConnected(*simURL, *minVehicles)
	})

	// Sprint 2 Check 1: GET /v1/vehicles/{vin}/state reflects telemetry with latency < 250ms
	mustPass("Sprint 2 [RF-08/RF-11/RNF-03]: Shadow State in Redis with ingest latency < 250ms", func() error {
		return verifyShadowStateAndLatency(*gatewayURL, vinA)
	})

	// Sprint 2 Check 2: Inject P0300 DTC -> CRITICAL alert emitted on Kafka `vehicle.alerts.dtc`
	mustPass("Sprint 2 [RF-03/RF-10]: Inject P0300 DTC -> CRITICAL alert in Kafka vehicle.alerts.dtc", func() error {
		return verifyDTCTriageAlert(ctx, *simURL, *kafkaBroker, vinA, "P0300")
	})

	// Sprint 3 Check 1: Send LOCK_DOORS (idempotent) -> transitions to EXECUTED & updates Shadow State
	mustPass("Sprint 3 [RF-04/RF-12/RF-13]: Remote LOCK_DOORS command -> idempotency + EXECUTED + state update", func() error {
		return verifyRemoteCommandFlow(ctx, *gatewayURL, vinA)
	})

	fmt.Println("\nALL ACCEPTANCE CHECKS PASSED!")
}

func mustPass(name string, fn func() error) {
	t0 := time.Now()
	if err := fn(); err != nil {
		fmt.Printf("[FAIL] %s (%s)\n       %v\n", name, time.Since(t0).Round(time.Millisecond), err)
		os.Exit(1)
	}
	fmt.Printf("[PASS] %s (%s)\n", name, time.Since(t0).Round(time.Millisecond))
}

func mustLoadManifest(certsDir string) pki.Manifest {
	raw, err := os.ReadFile(filepath.Join(certsDir, "vehicles", "manifest.json"))
	if err != nil {
		panic(fmt.Errorf("read manifest: %w", err))
	}
	var m pki.Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		panic(err)
	}
	if len(m.VINs) < 2 {
		panic("manifest requires at least 2 VINs")
	}
	return m
}

func verifyNoClientCertRejected(addr, certsDir, serverName string) error {
	caPEM, err := os.ReadFile(filepath.Join(certsDir, "ca.pem"))
	if err != nil {
		return err
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(caPEM)

	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
		ServerName: serverName,
	})
	if err != nil {
		return nil // Handshake rejected as expected
	}
	defer conn.Close()
	// TLS 1.3 sends post-handshake alert on first read/write
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = conn.Write([]byte{0x10, 0x00})
	buf := make([]byte, 16)
	if _, rErr := conn.Read(buf); rErr != nil {
		return nil // Alert received / connection terminated by broker
	}
	return fmt.Errorf("expected TLS 1.3 handshake without client cert to fail, but broker accepted traffic")
}

func verifyRogueCertRejected(addr, certsDir, serverName string) error {
	tlsCfg, err := tlsutil.NewClientMTLSConfig(
		filepath.Join(certsDir, "ca.pem"),
		filepath.Join(certsDir, "rogue", "rogue-vehicle.pem"),
		filepath.Join(certsDir, "rogue", "rogue-vehicle.key"),
		serverName,
	)
	if err != nil {
		return err
	}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, tlsCfg)
	if err != nil {
		return nil
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = conn.Write([]byte{0x10, 0x00})
	buf := make([]byte, 16)
	if _, rErr := conn.Read(buf); rErr != nil {
		return nil
	}
	return fmt.Errorf("expected rogue client certificate to be rejected by EMQX")
}

func verifyVINSpoofingBlocked(ctx context.Context, addr, certsDir, serverName, vinA, vinB string) error {
	tlsCfg, err := tlsutil.NewClientMTLSConfig(
		filepath.Join(certsDir, "ca.pem"),
		filepath.Join(certsDir, "vehicles", vinA+".pem"),
		filepath.Join(certsDir, "vehicles", vinA+".key"),
		serverName,
	)
	if err != nil {
		return err
	}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", addr, tlsCfg)
	if err != nil {
		return fmt.Errorf("valid vehicle %s failed to dial broker: %w", vinA, err)
	}
	defer conn.Close()

	client := paho.NewClient(paho.ClientConfig{Conn: conn})
	ca, err := client.Connect(ctx, &paho.Connect{
		KeepAlive:  30,
		CleanStart: true,
		ClientID:   "spoof-probe-" + uuid.NewString()[:8],
	})
	if err != nil {
		return fmt.Errorf("valid vehicle %s failed MQTT CONNECT: %w", vinA, err)
	}
	if ca.ReasonCode != 0 {
		return fmt.Errorf("unexpected CONNACK reason code: %d", ca.ReasonCode)
	}
	defer func() { _ = client.Disconnect(&paho.Disconnect{ReasonCode: 0}) }()

	payload, _ := codec.MarshalTelemetry(&autostreamv1.VehicleTelemetry{
		Vin:       vinB,
		Timestamp: timestamppb.Now(),
		SpeedKmh:  99.0,
	})
	// Attempt to publish to VIN_B's topic using VIN_A's certificate!
	resp, err := client.Publish(ctx, &paho.Publish{
		Topic:   fmt.Sprintf("vehicles/%s/telemetry", vinB),
		QoS:     1,
		Payload: payload,
	})
	if err != nil {
		// Disconnected or rejected by broker
		return nil
	}
	if resp != nil && resp.ReasonCode == 0x87 {
		// MQTT v5 0x87 = Not Authorized
		return nil
	}
	return fmt.Errorf("VIN spoofing was NOT blocked! PUBACK reason_code=0x%x", resp.ReasonCode)
}

func verifyFleetConnected(simURL string, minVehicles int) error {
	resp, err := http.Get(simURL + "/admin/vehicles")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var body struct {
		TotalVehicles     int `json:"total_vehicles"`
		ConnectedVehicles int `json:"connected_vehicles"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return err
	}
	if body.ConnectedVehicles < minVehicles {
		return fmt.Errorf("connected_vehicles=%d < required %d (total=%d)", body.ConnectedVehicles, minVehicles, body.TotalVehicles)
	}
	return nil
}

func verifyShadowStateAndLatency(gatewayURL, vin string) error {
	resp, err := http.Get(fmt.Sprintf("%s/v1/vehicles/%s/state", gatewayURL, vin))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("GET state returned %d: %s", resp.StatusCode, string(raw))
	}
	var st model.VehicleShadowState
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return err
	}
	if st.VIN != vin {
		return fmt.Errorf("unexpected VIN %q", st.VIN)
	}
	if st.IngestLatencyMs > 250.0 {
		return fmt.Errorf("ingest latency %.2fms exceeded RNF-03 target (<250ms)", st.IngestLatencyMs)
	}
	return nil
}

func verifyDTCTriageAlert(ctx context.Context, simURL, kafkaBroker, vin, dtcCode string) error {
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(kafkaBroker),
		kgo.ConsumeTopics("vehicle.alerts.dtc"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
	)
	if err != nil {
		return err
	}
	defer consumer.Close()

	// Ensure consumer is positioned at tail before injecting DTC
	warmCtx, warmCancel := context.WithTimeout(ctx, 1*time.Second)
	_ = consumer.PollFetches(warmCtx)
	warmCancel()

	// Inject P0300 into simulator
	reqBody, _ := json.Marshal(map[string]any{
		"vin":              vin,
		"type":             "dtc",
		"dtc_code":         dtcCode,
		"duration_seconds": 15,
	})
	resp, err := http.Post(simURL+"/admin/anomalies", "application/json", bytes.NewReader(reqBody))
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("inject anomaly returned HTTP %d", resp.StatusCode)
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		pollCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		fetches := consumer.PollFetches(pollCtx)
		cancel()

		var matched bool
		fetches.EachRecord(func(rec *kgo.Record) {
			var alert dtc.Alert
			if json.Unmarshal(rec.Value, &alert) == nil {
				if alert.VIN == vin && alert.DTCCode == dtcCode && alert.Severity == dtc.SeverityCritical {
					matched = true
				}
			}
		})
		if matched {
			return nil
		}
	}
	return fmt.Errorf("timed out waiting for CRITICAL %s alert for %s on vehicle.alerts.dtc", dtcCode, vin)
}

func verifyRemoteCommandFlow(ctx context.Context, gatewayURL, vin string) error {
	cmdID := "e2e-lock-" + uuid.NewString()[:8]
	payload, _ := json.Marshal(map[string]string{
		"command_id": cmdID,
		"action":     "LOCK_DOORS",
	})

	// 1. Dispatch LOCK_DOORS
	resp1, err := http.Post(fmt.Sprintf("%s/v1/vehicles/%s/commands", gatewayURL, vin), "application/json", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusAccepted {
		return fmt.Errorf("POST command expected 202, got %d", resp1.StatusCode)
	}

	// 2. Verify idempotency replay returns 200 OK
	resp2, err := http.Post(fmt.Sprintf("%s/v1/vehicles/%s/commands", gatewayURL, vin), "application/json", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		return fmt.Errorf("idempotent replay expected 200 OK, got %d", resp2.StatusCode)
	}

	// 3. Poll GET /v1/vehicles/{vin}/commands/{command_id} until EXECUTED
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		r, err := http.Get(fmt.Sprintf("%s/v1/vehicles/%s/commands/%s", gatewayURL, vin, cmdID))
		if err != nil {
			return err
		}
		var rec model.CommandRecord
		_ = json.NewDecoder(r.Body).Decode(&rec)
		r.Body.Close()

		if rec.Status == model.CommandStatusExecuted {
			// Verify Shadow State reflects driver_door_locked = true
			sr, err := http.Get(fmt.Sprintf("%s/v1/vehicles/%s/state", gatewayURL, vin))
			if err != nil {
				return err
			}
			var st model.VehicleShadowState
			_ = json.NewDecoder(sr.Body).Decode(&st)
			sr.Body.Close()
			if !st.DriverDoorLocked {
				return fmt.Errorf("command EXECUTED but Shadow State driver_door_locked is still false")
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
	return fmt.Errorf("command %s did not reach EXECUTED within 15s", cmdID)
}
