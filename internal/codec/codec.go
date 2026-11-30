package codec

import (
	"bytes"
	"encoding/base64"
	"fmt"

	autostreamv1 "github.com/autostream/autostream/gen/go/autostream/v1"
	"google.golang.org/protobuf/proto"
)

// MarshalTelemetry serializes VehicleTelemetry into binary Protobuf (RNF-02).
func MarshalTelemetry(msg *autostreamv1.VehicleTelemetry) ([]byte, error) {
	return proto.Marshal(msg)
}

// DecodeTelemetryPayload deserializes VehicleTelemetry from raw Protobuf bytes,
// transparently supporting base64-encoded payloads emitted by EMQX Kafka rules.
func DecodeTelemetryPayload(raw []byte) (*autostreamv1.VehicleTelemetry, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty telemetry payload")
	}

	var msg autostreamv1.VehicleTelemetry
	if err := proto.Unmarshal(raw, &msg); err == nil && msg.GetVin() != "" {
		return &msg, nil
	}

	trimmed := bytes.TrimSpace(raw)
	decoded, err := base64.StdEncoding.DecodeString(string(trimmed))
	if err != nil {
		return nil, fmt.Errorf("failed to decode telemetry as raw protobuf or base64: %w", err)
	}
	msg.Reset()
	if err := proto.Unmarshal(decoded, &msg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal base64-decoded telemetry protobuf: %w", err)
	}
	if msg.GetVin() == "" {
		return nil, fmt.Errorf("decoded telemetry missing VIN")
	}
	return &msg, nil
}

// MarshalCommand serializes VehicleCommand into binary Protobuf (RNF-02).
func MarshalCommand(cmd *autostreamv1.VehicleCommand) ([]byte, error) {
	return proto.Marshal(cmd)
}

// UnmarshalCommand deserializes VehicleCommand from raw Protobuf bytes.
func UnmarshalCommand(raw []byte) (*autostreamv1.VehicleCommand, error) {
	var cmd autostreamv1.VehicleCommand
	if err := proto.Unmarshal(raw, &cmd); err != nil {
		return nil, fmt.Errorf("unmarshal vehicle command: %w", err)
	}
	if cmd.GetCommandId() == "" || cmd.GetVin() == "" {
		return nil, fmt.Errorf("invalid vehicle command: missing command_id or vin")
	}
	return &cmd, nil
}

// MarshalCommandAck serializes VehicleCommandAck into binary Protobuf (RNF-02).
func MarshalCommandAck(ack *autostreamv1.VehicleCommandAck) ([]byte, error) {
	return proto.Marshal(ack)
}

// DecodeCommandAckPayload deserializes VehicleCommandAck from raw Protobuf or base64-encoded bytes.
func DecodeCommandAckPayload(raw []byte) (*autostreamv1.VehicleCommandAck, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty command ack payload")
	}

	var ack autostreamv1.VehicleCommandAck
	if err := proto.Unmarshal(raw, &ack); err == nil && ack.GetCommandId() != "" {
		return &ack, nil
	}

	trimmed := bytes.TrimSpace(raw)
	decoded, err := base64.StdEncoding.DecodeString(string(trimmed))
	if err != nil {
		return nil, fmt.Errorf("failed to decode command ack as raw protobuf or base64: %w", err)
	}
	ack.Reset()
	if err := proto.Unmarshal(decoded, &ack); err != nil {
		return nil, fmt.Errorf("failed to unmarshal base64-decoded command ack: %w", err)
	}
	if ack.GetCommandId() == "" {
		return nil, fmt.Errorf("decoded command ack missing command_id")
	}
	return &ack, nil
}
