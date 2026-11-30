package model

import (
	"fmt"
	"strings"
	"time"
)

const (
	VehiclesIndexKey = "autostream:vehicles:index"
	CommandTTL       = 30 * time.Second
)

// StateKey returns the Redis key storing the latest Shadow State for a VIN.
func StateKey(vin string) string {
	return fmt.Sprintf("autostream:vehicle:state:%s", strings.ToUpper(strings.TrimSpace(vin)))
}

// CommandKey returns the Redis key storing the command lifecycle for a VIN and command_id.
func CommandKey(vin, commandID string) string {
	return fmt.Sprintf("autostream:vehicle:command:%s:%s", strings.ToUpper(strings.TrimSpace(vin)), strings.TrimSpace(commandID))
}

// VehicleShadowState represents the latest known digital twin state stored in Redis (RF-08, RF-11).
type VehicleShadowState struct {
	VIN              string    `json:"vin"`
	Timestamp        time.Time `json:"timestamp"`
	UpdatedAt        time.Time `json:"updated_at"`
	SpeedKmh         float32   `json:"speed_kmh"`
	BatterySoC       float32   `json:"battery_soc_percent"`
	Latitude         float64   `json:"latitude"`
	Longitude        float64   `json:"longitude"`
	DriverDoorLocked bool      `json:"driver_door_locked"`
	DTCList          []string  `json:"dtc_list"`
	IngestLatencyMs  float64   `json:"ingest_latency_ms"`
}

// CommandStatus represents the lifecycle state of a remote vehicle command (RF-13).
type CommandStatus string

const (
	CommandStatusPending   CommandStatus = "PENDING"
	CommandStatusDelivered CommandStatus = "DELIVERED"
	CommandStatusExecuted  CommandStatus = "EXECUTED"
	CommandStatusExpired   CommandStatus = "EXPIRED"
	CommandStatusFailed    CommandStatus = "FAILED"
)

// AllowedActions enumerates remote commands supported by the virtual TCU fleet.
var AllowedActions = map[string]bool{
	"LOCK_DOORS":   true,
	"UNLOCK_DOORS": true,
	"HONK_HORN":    true,
	"FLASH_LIGHTS": true,
}

// CommandRecord tracks the end-to-end lifecycle of a remote command in Redis (RF-12, RF-13).
type CommandRecord struct {
	CommandID   string        `json:"command_id"`
	VIN         string        `json:"vin"`
	Action      string        `json:"action"`
	Status      CommandStatus `json:"status"`
	Message     string        `json:"message,omitempty"`
	TraceID     string        `json:"trace_id,omitempty"`
	CreatedAt   time.Time     `json:"created_at"`
	DeliveredAt *time.Time    `json:"delivered_at,omitempty"`
	ExecutedAt  *time.Time    `json:"executed_at,omitempty"`
	ExpiresAt   time.Time     `json:"expires_at"`
}

// EffectiveStatus resolves expiration lazily if the command TTL elapsed without execution.
func (c *CommandRecord) EffectiveStatus(now time.Time) CommandStatus {
	if c.Status == CommandStatusExecuted || c.Status == CommandStatusFailed || c.Status == CommandStatusExpired {
		return c.Status
	}
	if !c.ExpiresAt.IsZero() && now.After(c.ExpiresAt) {
		return CommandStatusExpired
	}
	return c.Status
}

// CanTransition enforces monotonic command lifecycle transitions:
// PENDING -> DELIVERED -> EXECUTED | FAILED | EXPIRED
// PENDING -> EXECUTED | FAILED | EXPIRED (handles async Kafka ordering where ACK arrives before EMQX delivered event).
func CanTransition(from, to CommandStatus) bool {
	if from == to {
		return true
	}
	switch from {
	case "":
		return true
	case CommandStatusPending:
		return to == CommandStatusDelivered || to == CommandStatusExecuted || to == CommandStatusFailed || to == CommandStatusExpired
	case CommandStatusDelivered:
		return to == CommandStatusExecuted || to == CommandStatusFailed || to == CommandStatusExpired
	case CommandStatusExpired:
		// If an ACK arrives right around TTL boundary after expiry, do not regress EXECUTED,
		// and do not downgrade EXPIRED back to DELIVERED.
		return to == CommandStatusExecuted
	case CommandStatusExecuted, CommandStatusFailed:
		return false
	default:
		return false
	}
}

// CommandDeliveryEvent represents an EMQX lifecycle event ($events/message_delivered or $events/message_dropped)
// forwarded to Kafka topic `vehicle.commands.events`.
type CommandDeliveryEvent struct {
	Event       string `json:"event"`
	VIN         string `json:"vin"`
	Topic       string `json:"topic"`
	CommandID   string `json:"command_id"`
	Reason      string `json:"reason,omitempty"`
	TimestampMs int64  `json:"timestamp"`
	Traceparent string `json:"traceparent,omitempty"`
}
