package pki

import (
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
)

func TestGenerateAllAndVerifyCertificates(t *testing.T) {
	dir := t.TempDir()
	cfg := DefaultConfig(dir)
	cfg.VehicleCount = 5

	manifest, err := GenerateAll(cfg)
	if err != nil {
		t.Fatalf("GenerateAll failed: %v", err)
	}
	if manifest.Count != 5 || len(manifest.VINs) != 5 {
		t.Fatalf("expected 5 VINs, got %d", manifest.Count)
	}

	caPool := x509.NewCertPool()
	caPEM, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatalf("read ca.pem: %v", err)
	}
	if !caPool.AppendCertsFromPEM(caPEM) {
		t.Fatal("failed to parse root CA")
	}

	// Verify EMQX server certificate
	srvCert := mustReadCert(t, filepath.Join(dir, "emqx.pem"))
	if _, err := srvCert.Verify(x509.VerifyOptions{
		DNSName:   "emqx",
		Roots:     caPool,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		t.Fatalf("EMQX server cert failed verification: %v", err)
	}

	// Verify API Gateway service certificate
	gwCert := mustReadCert(t, filepath.Join(dir, "api-gateway.pem"))
	if gwCert.Subject.CommonName != "autostream-api-gateway" {
		t.Fatalf("unexpected gateway CN: %q", gwCert.Subject.CommonName)
	}
	if _, err := gwCert.Verify(x509.VerifyOptions{
		Roots:     caPool,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}); err != nil {
		t.Fatalf("API gateway cert failed verification: %v", err)
	}

	// Verify each vehicle cert matches ISO 3779 VIN and chains to CA
	for _, vin := range manifest.VINs {
		if !VINPattern.MatchString(vin) {
			t.Fatalf("VIN %q does not match ISO 3779 pattern", vin)
		}
		vCert := mustReadCert(t, filepath.Join(dir, "vehicles", vin+".pem"))
		if vCert.Subject.CommonName != vin {
			t.Fatalf("expected vehicle CN=%q, got %q", vin, vCert.Subject.CommonName)
		}
		if _, err := vCert.Verify(x509.VerifyOptions{
			Roots:     caPool,
			KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		}); err != nil {
			t.Fatalf("vehicle cert %s failed verification: %v", vin, err)
		}
	}

	// Verify rogue certificate is REJECTED by trusted CA
	rogueCert := mustReadCert(t, filepath.Join(dir, "rogue", "rogue-vehicle.pem"))
	if _, err := rogueCert.Verify(x509.VerifyOptions{
		Roots:     caPool,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}); err == nil {
		t.Fatal("expected rogue certificate to fail CA verification, but it succeeded")
	}
}

func mustReadCert(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read cert %s: %v", path, err)
	}
	blk, _ := pem.Decode(raw)
	if blk == nil {
		t.Fatalf("decode PEM %s failed", path)
	}
	cert, err := x509.ParseCertificate(blk.Bytes)
	if err != nil {
		t.Fatalf("parse cert %s: %v", path, err)
	}
	return cert
}
