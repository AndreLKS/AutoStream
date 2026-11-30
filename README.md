# AutoStream — Cloud-Native Connected Vehicle & Telemetry Platform

**AutoStream** is a reference cloud architecture for Software-Defined Vehicles (SDV). It handles high-throughput vehicle telemetry ingestion, real-time Digital Twin state management, predictive fault (DTC) alerting, and resilient bidirectional remote commands under intermittent cellular connectivity.

Built using industry standards (**COVESA VSS**, **MQTT v5**, **mTLS / ISO 21434 concepts**), it bridges edge vehicle constraints with cloud-native scalability.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Edge["Simulated Vehicle Fleet (Edge)"]
        V1["Fleet Simulator\n(VINs + X.509 Certs)"]
    end

    subgraph Ingestion["Ingestion & Security Layer (K8s)"]
        EMQX["EMQX Cluster\n(MQTT v5 + mTLS)"]
    end

    subgraph Streaming["Event Backbone"]
        KAFKA["Apache Kafka\n(Partitioned by VIN)"]
    end

    subgraph Processing["Core Services"]
        TWIN["Digital Twin Engine\n(Shadow State)"]
        DTC["DTC Fault & Alert\nProcessor"]
        CMD["Remote Command\nAPI (REST/gRPC)"]
    end

    subgraph Storage["State & Analytics"]
        REDIS[("Redis\n(Hot Shadow State)")]
        TSDB[("TimescaleDB / ClickHouse\n(Time-Series & DTCs)")]
    end

    V1 -- "Telemetry (Protobuf / COVESA VSS)" --> EMQX
    EMQX -- "Rule Engine Bridge" --> KAFKA
    KAFKA --> TWIN --> REDIS
    KAFKA --> DTC --> TSDB
    CMD -- "QoS 1 + Short TTL" --> EMQX
    EMQX -- "Command Payload" --> V1
    CMD <--> REDIS
```

---

## Architectural Decision Records (ADRs)

### 1. COVESA VSS + Protobuf over JSON
* **Context:** Vehicles transmit telemetry over metered, unstable cellular networks (4G/5G).
* **Decision:** Modeled telemetry payloads strictly after the **COVESA Vehicle Signal Specification (VSS)** and serialized via **Protocol Buffers**.
* **Trade-off:** Slightly higher schema governance overhead in exchange for ~60–70% payload size reduction compared to JSON and strict contract compatibility across fleet firmware versions.

### 2. Per-Vehicle mTLS Authentication (ISO/SAE 21434 Alignment)
* **Context:** Shared API keys or weak credentials create fleet-wide blast radius if a single Telematics Control Unit (TCU) is compromised.
* **Decision:** Enforced mutual TLS (**mTLS**) at the EMQX broker layer, binding each vehicle's `VIN` to its X.509 client certificate Common Name (CN) with topic-level ACLs.
* **Result:** Prevents cross-vehicle spoofing and enables instant single-vehicle revocation without impacting the rest of the fleet.

### 3. Kafka Partitioning by VIN
* **Context:** Out-of-order telemetry messages corrupt Digital Twin state (e.g., an older `Door.IsLocked = false` overwriting a newer `true` state).
* **Decision:** Used the vehicle `VIN` as the Kafka partition key.
* **Result:** Guarantees strict chronological ordering per vehicle while scaling consumers horizontally across partitions.

### 4. Short-TTL & QoS 1 for Remote Commands
* **Context:** Sending a remote `UNLOCK_DOORS` command to a car parked in an underground garage without signal is dangerous if executed 20 minutes later when the car reconnects.
* **Decision:** Commands are dispatched via MQTT v5 with **QoS 1** and a strict **Message Expiry Interval (30s)**, requiring an explicit `ACK` from the vehicle to close the state transition.

---

## Tech Stack

* **Backend & Simulator:** `[Go / C++ / Python — ajuste para o que usou]`
* **Protocols & Serialization:** MQTT v5, gRPC, Protobuf, COVESA VSS
* **Messaging & Streaming:** EMQX, Apache Kafka
* **Storage:** Redis (Digital Twin Shadow State), `[TimescaleDB / ClickHouse]` (Time-series & DTC logs)
* **Infrastructure & SRE:** Kubernetes, Terraform, Docker, Prometheus, Grafana, OpenTelemetry

---

## Performance & Observability

> *Replace the values below with your actual load-test results and add a screenshot of your Grafana dashboard.*

* **Simulated Fleet Size:** `[ex: 500 concurrent vehicles]`
* **Sustained Throughput:** `[ex: 2,500 telemetry msg/sec]`
* **End-to-End Ingestion Latency (p99):** `[ex: < 45ms from Simulator to Redis Shadow State]`
* **Observability:** Full distributed tracing via OpenTelemetry and golden-signal dashboards in Grafana (broker connections, Kafka consumer lag, command ACK rate).

![Grafana Dashboard](./docs/assets/grafana-dashboard.png)

---

## Quick Start (Local)

```bash
# 1. Generate Root CA and fleet X.509 certificates
make certs

# 2. Provision local cluster / infrastructure
make infra-up   # or: docker compose up -d / terraform apply

# 3. Start the simulated fleet
make run-simulator VEHICLES=500
```