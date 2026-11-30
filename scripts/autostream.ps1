param(
    [Parameter(Position = 0)]
    [ValidateSet("help", "proto-gen", "certs", "build", "test", "up", "down", "ps", "logs", "verify-e2e", "tf-validate", "clean")]
    [string]$Task = "help",
    [int]$Vehicles = 500
)

$ErrorActionPreference = "Stop"
$ComposeFile = "deploy/local/docker-compose.yml"

switch ($Task) {
    "help" {
        Write-Host "AutoStream Windows PowerShell Task Runner" -ForegroundColor Cyan
        Write-Host "  .\scripts\autostream.ps1 proto-gen    - Generate Go Protobuf and gRPC code via buf"
        Write-Host "  .\scripts\autostream.ps1 certs        - Generate CA + $Vehicles per-VIN mTLS certificates"
        Write-Host "  .\scripts\autostream.ps1 build        - Build all Go binaries into .\bin"
        Write-Host "  .\scripts\autostream.ps1 test         - Run Go unit tests"
        Write-Host "  .\scripts\autostream.ps1 up           - Generate certs and start full Docker Compose stack"
        Write-Host "  .\scripts\autostream.ps1 down         - Tear down local Docker Compose stack & volumes"
        Write-Host "  .\scripts\autostream.ps1 ps           - Show container status"
        Write-Host "  .\scripts\autostream.ps1 logs         - Tail microservice logs"
        Write-Host "  .\scripts\autostream.ps1 verify-e2e   - Execute Sprint 1-3 E2E acceptance suite"
        Write-Host "  .\scripts\autostream.ps1 tf-validate  - Validate AWS Terraform modules"
        Write-Host "  .\scripts\autostream.ps1 clean        - Remove .\bin and .\certs"
    }
    "proto-gen" {
        buf generate
    }
    "certs" {
        go run ./cmd/certgen -out certs -vehicles $Vehicles
    }
    "build" {
        New-Item -ItemType Directory -Force -Path bin | Out-Null
        foreach ($svc in @("certgen", "fleet-simulator", "twin-engine", "telemetry-processor", "api-gateway", "verify-e2e")) {
            Write-Host "Building $svc..." -ForegroundColor Yellow
            go build -o "bin/$svc.exe" "./cmd/$svc"
        }
    }
    "test" {
        go test -v ./...
    }
    "up" {
        if (-not (Test-Path "certs/vehicles/manifest.json")) {
            go run ./cmd/certgen -out certs -vehicles $Vehicles
        }
        $env:VEHICLE_COUNT = "$Vehicles"
        docker compose -f $ComposeFile up --build -d
    }
    "down" {
        docker compose -f $ComposeFile down -v
    }
    "ps" {
        docker compose -f $ComposeFile ps
    }
    "logs" {
        docker compose -f $ComposeFile logs -f api-gateway twin-engine telemetry-processor fleet-simulator
    }
    "verify-e2e" {
        go run ./cmd/verify-e2e -certs certs -min-vehicles $Vehicles
    }
    "tf-validate" {
        Push-Location deploy/terraform
        try {
            terraform init -backend=false
            terraform fmt -check -recursive
            terraform validate
        } finally {
            Pop-Location
        }
    }
    "clean" {
        Remove-Item -Recurse -Force -ErrorAction SilentlyContinue bin, certs
    }
}
