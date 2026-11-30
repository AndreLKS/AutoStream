# AutoStream — Especificação de Requisitos e Arquitetura

**Versão:** 1.0  
**Domínio:** Connected Vehicle / Automotive Cloud Platform  
**Objetivo:** Construir uma plataforma cloud-native de telemetria veicular em tempo real, Digital Twin e comando remoto seguindo padrões reais da indústria automotiva (COVESA VSS, MQTT v5, mTLS, Protobuf e práticas alinhadas à ISO/SAE 21434).

---

## 1. Visão Geral da Arquitetura

O sistema simula o backend de nuvem de uma montadora (*OEM*) ou plataforma de telemática responsável por ingerir dados de uma frota conectada, manter o estado atualizado de cada veículo (*Shadow State*) e enviar comandos remotos de forma segura e resiliente.

```text
[Simulador de Frota (Go/C++)]
        │  MQTT v5 + mTLS (X.509 por VIN) + Protobuf (COVESA VSS)
        ▼
[Broker MQTT (EMQX em K8s)] ──────► [Apache Kafka (Particionado por VIN)]
        ▲                                      │
        │ (Comandos Remotos - QoS 1)           ├──► [Digital Twin Engine (Go)] ──► [Redis (Shadow State)]
        │                                      │
[API Gateway (REST / gRPC)] ◄──────────────────┴──► [Telemetry & DTC Processor] ──► [TimescaleDB / ClickHouse]
        │
[Observabilidade: OpenTelemetry + Prometheus + Grafana]
```

---

## 2. Requisitos Funcionais (RF)

### Módulo 1: Simulador de Frota (*Virtual TCU*)
* **RF-01 (Instanciação Concorrente):** O simulador deve ser capaz de instanciar e manter conexões simultâneas de no mínimo **500 veículos virtuais**, cada um identificado por um `VIN` (*Vehicle Identification Number*) único de 17 caracteres.
* **RF-02 (Geração de Telemetria Padronizada):** Cada veículo deve publicar pacotes de telemetria a cada **2 segundos** (configurável), contendo sinais mapeados no padrão **COVESA VSS** e serializados em **Protobuf**:
  * `Vehicle.Speed` (km/h)
  * `Vehicle.Powertrain.TractionBattery.StateOfCharge.Current` (%)
  * `Vehicle.CurrentLocation.Latitude` e `Longitude`
  * `Vehicle.Cabin.Door.Row1.DriverSide.IsLocked` (bool)
  * `Vehicle.OBD.DTCList` (lista de códigos de falha, ex: `P0300`, `P0562`)
* **RF-03 (Injeção de Anomalias e Falhas):** O simulador deve permitir injetar eventos anômalos sob demanda ou aleatoriamente (queda de conexão/túnel, bateria crítica < 10%, ou emissão de código DTC crítico).
* **RF-04 (Recebimento de Comandos Remotos):** Cada veículo deve assinar o tópico `vehicles/{vin}/commands`, processar ordens recebidas (ex: `LOCK_DOORS`, `UNLOCK_DOORS`), atualizar seu estado interno e publicar a confirmação (*ACK*) no próximo ciclo ou imediatamente.

### Módulo 2: Camada de Ingestão e Mensageria
* **RF-05 (Broker MQTT v5):** O cluster **EMQX** deve aceitar conexões MQTT v5.0 na porta segura (8883) e rejeitar qualquer conexão sem certificado de cliente válido.
* **RF-06 (Validação de Identidade por VIN):** O broker deve garantir que um veículo autenticado com o certificado `CN=<VIN_A>` só possa publicar em `vehicles/<VIN_A>/telemetry` e assinar `vehicles/<VIN_A>/commands` (prevenção de *spoofing*).
* **RF-07 (Roteamento para Kafka):** Todas as mensagens de telemetria recebidas pelo EMQX devem ser encaminhadas para o tópico Kafka `vehicle.telemetry.raw`, utilizando o `VIN` como **Partition Key** para garantir ordenação cronológica estrita por veículo.

### Módulo 3: Digital Twin & Histórico
* **RF-08 (Manutenção de Shadow State):** O serviço *Digital Twin Engine* deve consumir eventos do Kafka, deserializar o Protobuf e atualizar o estado mais recente do veículo no **Redis** (estrutura Hash ou JSON indexada por `VIN`).
* **RF-09 (Persistência de Séries Temporais):** O processador de telemetria deve gravar o histórico de sinais em lote (*batch insert*) no **TimescaleDB** (ou **ClickHouse**) para consultas analíticas e auditoria.
* **RF-10 (Triagem de Falhas - DTC):** Ao detectar um código em `Vehicle.OBD.DTCList`, o sistema deve gerar um evento de alerta estruturado no tópico `vehicle.alerts.dtc` com severidade (`WARNING` ou `CRITICAL`) e timestamp.

### Módulo 4: API de Consulta e Comando Remoto
* **RF-11 (Consulta de Estado):** A API deve expor `GET /v1/vehicles/{vin}/state` retornando o estado atual do veículo diretamente do Redis (sem acordar/consultar o veículo físico).
* **RF-12 (Envio de Comando Remoto):** A API deve expor `POST /v1/vehicles/{vin}/commands` aceitando comandos com `command_id` (para idempotência), publicando no EMQX com **QoS 1** e **Message Expiry Interval (TTL) de 30 segundos**.
* **RF-13 (Rastreamento de Status do Comando):** A API deve expor `GET /v1/vehicles/{vin}/commands/{command_id}` indicando o ciclo de vida do comando: `PENDING` → `DELIVERED` → `EXECUTED` ou `EXPIRED`.

---

## 3. Requisitos Não-Funcionais (RNF)

### Segurança e Conformidade (Alinhado à ISO/SAE 21434)
* **RNF-01 (mTLS Obrigatório):** Toda comunicação entre veículos e o broker MQTT deve usar TLS 1.3 com autenticação mútua (mTLS) baseada em uma Autoridade Certificadora (CA) própria (gerada via script/OpenSSL ou HashiCorp Vault).
* **RNF-02 (Payload Binário):** É proibido o uso de JSON na comunicação Veículo ↔ Nuvem; toda telemetria deve trafegar em **Protobuf** para otimização de banda móvel (4G/5G).

### Performance e Escalabilidade
* **RNF-03 (Latência End-to-End):** A latência p99 entre a publicação da telemetria pelo simulador e a atualização do *Shadow State* no Redis deve ser inferior a **250ms** em ambiente local/cloud.
* **RNF-04 (Throughput):** A pipeline deve suportar no mínimo **250 mensagens/segundo** contínuas (500 veículos × 0,5 msg/s) sem acúmulo de *consumer lag* no Kafka.
* **RNF-05 (Resiliência a Desconexões):** O simulador deve implementar reconexão com *exponential backoff* e *jitter*, simulando perda de sinal celular.

### Infraestrutura como Código (IaC) e Observabilidade
* **RNF-06 (Reprodutibilidade Local):** Todo o ambiente (EMQX, Kafka, Redis, TimescaleDB, serviços e observabilidade) deve subir com um único comando (`make up` ou `docker compose` / `Kind + Helm`).
* **RNF-07 (Cloud-Ready via Terraform):** O repositório deve conter módulos **Terraform** prontos (validados com `terraform validate` / `plan`) demonstrando o provisionamento equivalente na AWS (EKS, MSK, ElastiCache e IAM/KMS).
* **RNF-08 (Observabilidade SRE):** Todos os microsserviços devem expor métricas **Prometheus** (`/metrics`), logs estruturados em JSON e rastreamento distribuído via **OpenTelemetry** (trace completo do envio de comando até o ACK), com dashboards versionados no **Grafana**.

---

## 4. Contrato de Dados Inicial (Protobuf / COVESA VSS)

```protobuf
syntax = "proto3";

package autostream.v1;

import "google/protobuf/timestamp.proto";

message VehicleTelemetry {
  string vin = 1;
  google.protobuf.Timestamp timestamp = 2;

  // COVESA VSS Mapped Signals
  float speed_kmh = 3;                      // Vehicle.Speed
  float battery_soc_percent = 4;            // Vehicle.Powertrain.TractionBattery.StateOfCharge.Current
  Location current_location = 5;            // Vehicle.CurrentLocation
  bool driver_door_locked = 6;              // Vehicle.Cabin.Door.Row1.DriverSide.IsLocked
  repeated string dtc_list = 7;             // Vehicle.OBD.DTCList
}

message Location {
  double latitude = 1;
  double longitude = 2;
}

message VehicleCommand {
  string command_id = 1;
  string vin = 2;
  string action = 3; // ex: "LOCK_DOORS", "UNLOCK_DOORS"
  google.protobuf.Timestamp issued_at = 4;
}
```

---

## 5. Estrutura de Repositório Sugerida

```text
autostream/
├── cmd/
│   ├── fleet-simulator/     # Simulador de veículos (Go ou C++)
│   ├── twin-engine/         # Consumidor Kafka -> Redis + Alertas DTC
│   └── api-gateway/         # API REST/gRPC de consulta e comandos
├── proto/                   # Definições .proto (COVESA VSS)
├── deploy/
│   ├── local/               # Docker Compose / Kind + Helm charts
│   ├── terraform/           # Módulos IaC para AWS (EKS, MSK, etc.)
│   └── observability/       # Dashboards Grafana e regras Prometheus
├── scripts/                 # Geração de CA e certificados mTLS por VIN
├── Makefile                 # Automação de build, proto-gen, up/down e testes
└── README.md                # Diagramas de arquitetura e decisões técnicas (ADRs)
```

---

## 6. Critérios de Aceite (Definition of Done por Sprint)

* **Sprint 1 (Ingestão & Segurança):** 500 veículos virtuais autenticados via mTLS publicando Protobuf no EMQX; tentativa de conexão sem certificado ou com VIN trocado é bloqueada pelo broker.
* **Sprint 2 (Digital Twin & Dados):** Mensagens fluindo do EMQX → Kafka → Redis e TimescaleDB; consulta `GET /v1/vehicles/{vin}/state` reflete a telemetria em < 250ms; injeção de código `P0300` gera evento no tópico de alertas.
* **Sprint 3 (Comandos, IaC & SRE):** Envio de `LOCK_DOORS` altera o estado no simulador e retorna `EXECUTED`; dashboard do Grafana exibe taxa de mensagens/s, *consumer lag* e latência p99; `terraform validate` passa sem erros e `README.md` documenta toda a arquitetura.