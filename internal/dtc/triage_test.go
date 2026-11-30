package dtc

import "testing"

func TestClassifyDTC(t *testing.T) {
	tests := []struct {
		code     string
		severity Severity
	}{
		{"P0300", SeverityCritical},
		{"p0562", SeverityCritical},
		{"P0A80", SeverityCritical},
		{"U0100", SeverityCritical},
		{"P0420", SeverityWarning},
		{"P0171", SeverityWarning},
		{"P0304", SeverityCritical}, // Unknown ignition misfire prefix
		{"C1234", SeverityWarning},
	}

	for _, tc := range tests {
		def := Classify(tc.code)
		if def.Severity != tc.severity {
			t.Errorf("Classify(%q): expected severity %s, got %s", tc.code, tc.severity, def.Severity)
		}
	}
}
