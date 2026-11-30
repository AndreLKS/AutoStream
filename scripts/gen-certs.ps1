param(
    [string]$OutDir = "certs",
    [int]$Vehicles = 500
)

$ErrorActionPreference = "Stop"

Write-Host "[PKI] Generating AutoStream mTLS certificates for $Vehicles vehicles into '$OutDir'..."
go run ./cmd/certgen -out $OutDir -vehicles $Vehicles
