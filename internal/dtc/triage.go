package dtc

import (
	"strings"
	"time"
)

// Severity represents the triage severity of an OBD-II Diagnostic Trouble Code (RF-10).
type Severity string

const (
	SeverityWarning  Severity = "WARNING"
	SeverityCritical Severity = "CRITICAL"
)

// Definition holds automotive metadata for a known SAE J2012 / OBD-II DTC.
type Definition struct {
	Code        string
	Severity    Severity
	Subsystem   string
	Description string
}

// Alert is the structured event emitted to Kafka topic `vehicle.alerts.dtc`.
type Alert struct {
	AlertID          string    `json:"alert_id"`
	VIN              string    `json:"vin"`
	DTCCode          string    `json:"dtc_code"`
	Severity         Severity  `json:"severity"`
	Subsystem        string    `json:"subsystem"`
	Description      string    `json:"description"`
	SpeedKmh         float32   `json:"speed_kmh"`
	BatterySoC       float32   `json:"battery_soc_percent"`
	Latitude         float64   `json:"latitude"`
	Longitude        float64   `json:"longitude"`
	VehicleTimestamp time.Time `json:"vehicle_timestamp"`
	DetectedAt       time.Time `json:"detected_at"`
	TraceID          string    `json:"trace_id,omitempty"`
}

var catalog = map[string]Definition{
	"P0300": {
		Code:        "P0300",
		Severity:    SeverityCritical,
		Subsystem:   "Powertrain.Ignition",
		Description: "Random/Multiple Cylinder Misfire Detected",
	},
	"P0562": {
		Code:        "P0562",
		Severity:    SeverityCritical,
		Subsystem:   "Powertrain.Electrical",
		Description: "System Voltage Low",
	},
	"P0A80": {
		Code:        "P0A80",
		Severity:    SeverityCritical,
		Subsystem:   "Powertrain.TractionBattery",
		Description: "Replace Traction Battery Pack",
	},
	"P0A1F": {
		Code:        "P0A1F",
		Severity:    SeverityCritical,
		Subsystem:   "Powertrain.TractionBattery",
		Description: "Battery Energy Control Module Fault",
	},
	"P0217": {
		Code:        "P0217",
		Severity:    SeverityCritical,
		Subsystem:   "Powertrain.Thermal",
		Description: "Powertrain Over Temperature Condition",
	},
	"U0100": {
		Code:        "U0100",
		Severity:    SeverityCritical,
		Subsystem:   "Network.CAN",
		Description: "Lost Communication With ECM/PCM",
	},
	"P0171": {
		Code:        "P0171",
		Severity:    SeverityWarning,
		Subsystem:   "Powertrain.Fuel",
		Description: "System Too Lean (Bank 1)",
	},
	"P0420": {
		Code:        "P0420",
		Severity:    SeverityWarning,
		Subsystem:   "Powertrain.Emissions",
		Description: "Catalyst System Efficiency Below Threshold",
	},
	"C0035": {
		Code:        "C0035",
		Severity:    SeverityWarning,
		Subsystem:   "Chassis.ABS",
		Description: "Left Front Wheel Speed Sensor Circuit",
	},
	"B0001": {
		Code:        "B0001",
		Severity:    SeverityCritical,
		Subsystem:   "Body.SRS",
		Description: "Driver Frontal Stage 1 Deployment Control",
	},
}

// Classify maps an OBD-II DTC string to its automotive severity and metadata.
func Classify(code string) Definition {
	normalized := strings.ToUpper(strings.TrimSpace(code))
	if def, ok := catalog[normalized]; ok {
		return def
	}
	severity := SeverityWarning
	subsystem := "OBD.General"
	switch {
	case strings.HasPrefix(normalized, "P0A"), strings.HasPrefix(normalized, "P03"):
		severity = SeverityCritical
		subsystem = "Powertrain.Critical"
	case strings.HasPrefix(normalized, "U01"):
		severity = SeverityCritical
		subsystem = "Network.CAN"
	case strings.HasPrefix(normalized, "P"):
		subsystem = "Powertrain"
	case strings.HasPrefix(normalized, "C"):
		subsystem = "Chassis"
	case strings.HasPrefix(normalized, "B"):
		subsystem = "Body"
	case strings.HasPrefix(normalized, "U"):
		subsystem = "Network"
	}
	return Definition{
		Code:        normalized,
		Severity:    severity,
		Subsystem:   subsystem,
		Description: "Unclassified OBD-II Diagnostic Trouble Code",
	}
}
