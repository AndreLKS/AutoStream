package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/autostream/autostream/internal/pki"
)

func main() {
	outDir := flag.String("out", "certs", "Output directory for CA, broker, gateway, and per-VIN certificates")
	count := flag.Int("vehicles", 500, "Number of virtual vehicle X.509 certificates to generate (CN=<VIN>)")
	validDays := flag.Int("days", 365, "Certificate validity in days")
	prefix := flag.String("prefix", "1ATSM2026EV", "11-character ISO 3779 VIN prefix")
	flag.Parse()

	start := time.Now()
	cfg := pki.DefaultConfig(*outDir)
	cfg.VehicleCount = *count
	cfg.ValidDays = *validDays
	cfg.VINPrefix = *prefix

	manifest, err := pki.GenerateAll(cfg)
	if err != nil {
		log.Fatalf("certgen failed: %v", err)
	}

	fmt.Fprintf(os.Stdout, "AutoStream PKI generated in %s:\n", time.Since(start).Round(time.Millisecond))
	fmt.Fprintf(os.Stdout, "  Output Dir : %s\n", *outDir)
	fmt.Fprintf(os.Stdout, "  Root CA    : %s/ca.pem\n", *outDir)
	fmt.Fprintf(os.Stdout, "  EMQX Cert  : %s/emqx.pem\n", *outDir)
	fmt.Fprintf(os.Stdout, "  API GW Cert: %s/api-gateway.pem (CN=autostream-api-gateway)\n", *outDir)
	fmt.Fprintf(os.Stdout, "  Vehicles   : %d certs (%s .. %s)\n", manifest.Count, manifest.VINs[0], manifest.VINs[len(manifest.VINs)-1])
}
