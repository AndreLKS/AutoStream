package codec

import (
	"encoding/base64"
	"testing"
	"time"

	autostreamv1 "github.com/autostream/autostream/gen/go/autostream/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestTelemetryRawAndBase64RoundTrip(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Millisecond)
	orig := &autostreamv1.VehicleTelemetry{
		Vin:               "1ATSM2026EV000001",
		Timestamp:         timestamppb.New(now),
		SpeedKmh:          88.5,
		BatterySocPercent: 64.25,
		CurrentLocation: &autostreamv1.Location{
			Latitude:  -23.55052,
			Longitude: -46.63331,
		},
		DriverDoorLocked: true,
		DtcList:          []string{"P0300", "P0562"},
	}

	raw, err := MarshalTelemetry(orig)
	if err != nil {
		t.Fatalf("MarshalTelemetry failed: %v", err)
	}

	// Raw Protobuf decode
	dec, err := DecodeTelemetryPayload(raw)
	if err != nil {
		t.Fatalf("DecodeTelemetryPayload(raw) failed: %v", err)
	}
	if dec.GetVin() != orig.GetVin() || dec.GetSpeedKmh() != orig.GetSpeedKmh() || len(dec.GetDtcList()) != 2 {
		t.Fatalf("decoded raw telemetry mismatch: %+v", dec)
	}

	// Base64-wrapped Protobuf decode (as emitted by EMQX base64_encode rule)
	b64 := []byte(base64.StdEncoding.EncodeToString(raw))
	decB64, err := DecodeTelemetryPayload(b64)
	if err != nil {
		t.Fatalf("DecodeTelemetryPayload(b64) failed: %v", err)
	}
	if decB64.GetVin() != orig.GetVin() || !decB64.GetDriverDoorLocked() {
		t.Fatalf("decoded base64 telemetry mismatch: %+v", decB64)
	}
}

func TestCommandAndAckRoundTrip(t *testing.T) {
	cmd := &autostreamv1.VehicleCommand{
		CommandId: "cmd-001",
		Vin:       "1ATSM2026EV000001",
		Action:    "LOCK_DOORS",
		IssuedAt:  timestamppb.Now(),
	}
	rawCmd, err := MarshalCommand(cmd)
	if err != nil {
		t.Fatalf("MarshalCommand: %v", err)
	}
	decCmd, err := UnmarshalCommand(rawCmd)
	if err != nil {
		t.Fatalf("UnmarshalCommand: %v", err)
	}
	if decCmd.GetCommandId() != "cmd-001" || decCmd.GetAction() != "LOCK_DOORS" {
		t.Fatalf("unexpected decoded command: %+v", decCmd)
	}

	ack := &autostreamv1.VehicleCommandAck{
		CommandId:        "cmd-001",
		Vin:              "1ATSM2026EV000001",
		Action:           "LOCK_DOORS",
		Status:           autostreamv1.CommandExecutionStatus_COMMAND_EXECUTION_STATUS_EXECUTED,
		Message:          "driver door locked",
		DriverDoorLocked: true,
		ExecutedAt:       timestamppb.Now(),
	}
	rawAck, err := MarshalCommandAck(ack)
	if err != nil {
		t.Fatalf("MarshalCommandAck: %v", err)
	}
	decAck, err := DecodeCommandAckPayload([]byte(base64.StdEncoding.EncodeToString(rawAck)))
	if err != nil {
		t.Fatalf("DecodeCommandAckPayload: %v", err)
	}
	if decAck.GetStatus() != autostreamv1.CommandExecutionStatus_COMMAND_EXECUTION_STATUS_EXECUTED || !decAck.GetDriverDoorLocked() {
		t.Fatalf("unexpected decoded ack: %+v", decAck)
	}
}
