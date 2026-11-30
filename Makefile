.PHONY: help proto-gen certs build test up down logs ps verify-e2e tf-validate clean

COMPOSE_FILE := deploy/local/docker-compose.yml
VEHICLES     ?= 500

help: ## Show available AutoStream automation targets
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

proto-gen: ## Generate Go Protobuf and gRPC stubs from proto/autostream/v1/*.proto
	buf generate

certs: ## Generate Root CA, EMQX cert, API Gateway cert, and per-VIN mTLS certificates
	go run ./cmd/certgen -out certs -vehicles $(VEHICLES)

build: ## Compile all AutoStream Go binaries into ./bin
	@mkdir -p bin
	go build -o bin/certgen ./cmd/certgen
	go build -o bin/fleet-simulator ./cmd/fleet-simulator
	go build -o bin/twin-engine ./cmd/twin-engine
	go build -o bin/telemetry-processor ./cmd/telemetry-processor
	go build -o bin/api-gateway ./cmd/api-gateway
	go build -o bin/verify-e2e ./cmd/verify-e2e

test: ## Run Go unit and component tests
	go test -v ./...

up: certs ## Provision PKI and start the entire AutoStream platform locally (RNF-06)
	docker compose -f $(COMPOSE_FILE) up --build -d

down: ## Stop and remove local containers and volumes
	docker compose -f $(COMPOSE_FILE) down -v

ps: ## Show running stack container status
	docker compose -f $(COMPOSE_FILE) ps

logs: ## Follow logs from all microservices
	docker compose -f $(COMPOSE_FILE) logs -f api-gateway twin-engine telemetry-processor fleet-simulator

verify-e2e: ## Run Sprint 1-3 security, latency, DTC, and remote command E2E checks
	go run ./cmd/verify-e2e -certs certs -min-vehicles $(VEHICLES)

tf-validate: ## Format-check and validate AWS Terraform IaC modules (RNF-07)
	cd deploy/terraform && terraform init -backend=false && terraform fmt -check -recursive && terraform validate

clean: ## Remove build artifacts and generated local certificates
	rm -rf bin certs
