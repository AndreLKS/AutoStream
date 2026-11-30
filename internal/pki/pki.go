package pki

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"time"
)

// VINPattern matches ISO 3779 17-character Vehicle Identification Numbers (no I, O, Q).
var VINPattern = regexp.MustCompile(`^[A-HJ-NPR-Z0-9]{17}$`)

// Manifest records generated fleet VINs and certificate locations.
type Manifest struct {
	GeneratedAt string   `json:"generated_at"`
	Count       int      `json:"count"`
	CAFile      string   `json:"ca_file"`
	VINs        []string `json:"vins"`
}

// Config controls PKI generation for local and CI environments.
type Config struct {
	OutputDir    string
	VehicleCount int
	ValidDays    int
	VINPrefix    string // 11-char valid VIN prefix (no I, O, Q)
	ServerHosts  []string
	ServerIPs    []string
}

// DefaultConfig returns sensible defaults aligned with RF-01 (500 vehicles) and RNF-01 (mTLS).
func DefaultConfig(outputDir string) Config {
	return Config{
		OutputDir:    outputDir,
		VehicleCount: 500,
		ValidDays:    365,
		VINPrefix:    "1ATSM2026EV", // 11 valid ISO 3779 characters
		ServerHosts: []string{
			"emqx",
			"localhost",
			"emqx.autostream.local",
			"emqx.default.svc.cluster.local",
		},
		ServerIPs: []string{"127.0.0.1", "::1"},
	}
}

// GenerateVIN creates a deterministic, valid 17-character ISO 3779 VIN.
func GenerateVIN(prefix string, index int) (string, error) {
	if len(prefix) != 11 {
		return "", fmt.Errorf("VIN prefix must be 11 characters, got %d", len(prefix))
	}
	vin := fmt.Sprintf("%s%06d", prefix, index)
	if !VINPattern.MatchString(vin) {
		return "", fmt.Errorf("generated VIN %q is invalid under ISO 3779", vin)
	}
	return vin, nil
}

// GenerateAll builds the Root CA, EMQX server certificate, API Gateway service certificate,
// N per-VIN vehicle client certificates, and a rogue untrusted certificate for security testing.
func GenerateAll(cfg Config) (*Manifest, error) {
	if cfg.VehicleCount < 1 {
		return nil, fmt.Errorf("vehicle count must be >= 1")
	}
	if cfg.ValidDays <= 0 {
		cfg.ValidDays = 365
	}
	if cfg.VINPrefix == "" {
		cfg.VINPrefix = "1ATSM2026EV"
	}

	vehiclesDir := filepath.Join(cfg.OutputDir, "vehicles")
	if err := os.MkdirAll(vehiclesDir, 0o755); err != nil {
		return nil, fmt.Errorf("create output dir: %w", err)
	}

	// 1. Root CA
	caCert, caKey, err := generateCA("AutoStream Automotive Root CA", cfg.ValidDays*5)
	if err != nil {
		return nil, fmt.Errorf("generate root CA: %w", err)
	}
	if err := writeCertAndKey(cfg.OutputDir, "ca", caCert, caKey); err != nil {
		return nil, err
	}

	// 2. EMQX Server Certificate
	ips := make([]net.IP, 0, len(cfg.ServerIPs))
	for _, rawIP := range cfg.ServerIPs {
		if ip := net.ParseIP(rawIP); ip != nil {
			ips = append(ips, ip)
		}
	}
	serverCert, serverKey, err := generateLeafCert(caCert, caKey, leafParams{
		CommonName: "emqx",
		Org:        "AutoStream Cloud Broker",
		DNSNames:   cfg.ServerHosts,
		IPs:        ips,
		ExtUsages:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		ValidDays:  cfg.ValidDays,
	})
	if err != nil {
		return nil, fmt.Errorf("generate server cert: %w", err)
	}
	if err := writeCertAndKey(cfg.OutputDir, "emqx", serverCert, serverKey); err != nil {
		return nil, err
	}

	// 3. API Gateway Service Client Certificate (CN=autostream-api-gateway)
	gwCert, gwKey, err := generateLeafCert(caCert, caKey, leafParams{
		CommonName: "autostream-api-gateway",
		Org:        "AutoStream Cloud Services",
		ExtUsages:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		ValidDays:  cfg.ValidDays,
	})
	if err != nil {
		return nil, fmt.Errorf("generate api-gateway cert: %w", err)
	}
	if err := writeCertAndKey(cfg.OutputDir, "api-gateway", gwCert, gwKey); err != nil {
		return nil, err
	}

	// 4. Vehicle Client Certificates (CN=<VIN>)
	vins := make([]string, 0, cfg.VehicleCount)
	for i := 1; i <= cfg.VehicleCount; i++ {
		vin, err := GenerateVIN(cfg.VINPrefix, i)
		if err != nil {
			return nil, err
		}
		vCert, vKey, err := generateLeafCert(caCert, caKey, leafParams{
			CommonName: vin,
			Org:        "AutoStream Connected Fleet",
			ExtUsages:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
			ValidDays:  cfg.ValidDays,
		})
		if err != nil {
			return nil, fmt.Errorf("generate cert for VIN %s: %w", vin, err)
		}
		if err := writeCertAndKey(vehiclesDir, vin, vCert, vKey); err != nil {
			return nil, err
		}
		vins = append(vins, vin)
	}

	// 5. Rogue CA & Rogue Vehicle Cert (for automated negative mTLS verification)
	rogueDir := filepath.Join(cfg.OutputDir, "rogue")
	if err := os.MkdirAll(rogueDir, 0o755); err != nil {
		return nil, err
	}
	rogueCA, rogueCAKey, err := generateCA("Untrusted Rogue CA", 30)
	if err != nil {
		return nil, err
	}
	rogueCert, rogueKey, err := generateLeafCert(rogueCA, rogueCAKey, leafParams{
		CommonName: vins[0],
		Org:        "Untrusted Attacker",
		ExtUsages:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
		ValidDays:  30,
	})
	if err != nil {
		return nil, err
	}
	if err := writeCertAndKey(rogueDir, "rogue-vehicle", rogueCert, rogueKey); err != nil {
		return nil, err
	}

	manifest := &Manifest{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Count:       len(vins),
		CAFile:      "ca.pem",
		VINs:        vins,
	}
	rawManifest, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(vehiclesDir, "manifest.json"), rawManifest, 0o644); err != nil {
		return nil, fmt.Errorf("write manifest: %w", err)
	}
	return manifest, nil
}

type leafParams struct {
	CommonName string
	Org        string
	DNSNames   []string
	IPs        []net.IP
	ExtUsages  []x509.ExtKeyUsage
	ValidDays  int
}

func randomSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	return rand.Int(rand.Reader, limit)
}

func generateCA(commonName string, validDays int) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, nil, err
	}
	now := time.Now().UTC().Add(-5 * time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   commonName,
			Organization: []string{"AutoStream OEM PKI"},
			Country:      []string{"BR"},
		},
		NotBefore:             now,
		NotAfter:              now.AddDate(0, 0, validDays),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLen:            1,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	return cert, key, err
}

func generateLeafCert(caCert *x509.Certificate, caKey *ecdsa.PrivateKey, p leafParams) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, nil, err
	}
	now := time.Now().UTC().Add(-5 * time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   p.CommonName,
			Organization: []string{p.Org},
			Country:      []string{"BR"},
		},
		NotBefore:             now,
		NotAfter:              now.AddDate(0, 0, p.ValidDays),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           p.ExtUsages,
		BasicConstraintsValid: true,
		DNSNames:              p.DNSNames,
		IPAddresses:           p.IPs,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	return cert, key, err
}

func writeCertAndKey(dir, name string, cert *x509.Certificate, key *ecdsa.PrivateKey) error {
	certPath := filepath.Join(dir, name+".pem")
	keyPath := filepath.Join(dir, name+".key")

	certPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: cert.Raw,
	})
	if err := os.WriteFile(certPath, certPEM, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", certPath, err)
	}

	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return fmt.Errorf("marshal key %s: %w", name, err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "EC PRIVATE KEY",
		Bytes: keyDER,
	})
	// 0644 in local Docker bind-mount so non-root EMQX container user (uid 1000) can read mounted certs.
	// Production deployments mount keys via Kubernetes Secrets / KMS with 0400 permissions.
	if err := os.WriteFile(keyPath, keyPEM, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", keyPath, err)
	}
	return nil
}
