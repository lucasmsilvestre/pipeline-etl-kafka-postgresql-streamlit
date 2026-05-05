# Real-time ETL Pipeline — Brapi + Kafka + PostgreSQL

Real-time ETL pipeline that ingests Brazilian stock quotes from the Brapi API, processes them via Kafka, and stores them in PostgreSQL, with observability via Prometheus and Grafana.

The project serves as a demonstration of classic data engineering skills: messaging, transformation, idempotent loading, and operational monitoring — all reproducible locally via Docker Compose.

## Architecture

```
Brapi API
    │
    ▼
ingest_agent  ──► Kafka: stocks.raw
                        │
                        ▼
                  transform_agent ──► Kafka: stocks.curated ──► load_agent ──► PostgreSQL
                                 └──► Kafka: stocks.dlq

Prometheus ◄── scrape ── app:8000
    │
    ▼
Grafana (dashboards)
```

## How to Run

**Prerequisites:** Docker and Docker Compose installed.

```bash
# 1. Copy the environment variables
cp .env.example .env

# 2. Edit .env and fill BRAPI_TOKEN with your token from [https://brapi.dev](https://brapi.dev)
nano .env

# 3. Spin up the environment
docker compose up --build
```

## Data Flow

| Stage | Component | Description |
|-------|-----------|-------------|
| Ingestion | `ingest_agent` | Fetches quotes from Brapi every 60s and publishes to `stocks.raw` |
| Transformation | `transform_agent` | Validates schema with Pydantic; routes to `stocks.curated` or `stocks.dlq` |
| Loading | `load_agent` | Consumes `stocks.curated` and inserts into PostgreSQL with idempotency |

## Validation

**Check events in Kafka:**
```bash
# Raw events
docker compose exec kafka kafka-console-consumer \\
  --bootstrap-server localhost:9092 --topic stocks.raw --from-beginning

# Curated events
docker compose exec kafka kafka-console-consumer \\
  --bootstrap-server localhost:9092 --topic stocks.curated --from-beginning

# Dead Letter Queue
docker compose exec kafka kafka-console-consumer \\
  --bootstrap-server localhost:9092 --topic stocks.dlq --from-beginning
```

**Check data in PostgreSQL:**
```bash
docker compose exec postgres psql -U etl -d etl_db \\
  -c "SELECT symbol, price, currency, to_timestamp(timestamp_epoch) FROM stock_quotes ORDER BY inserted_at DESC LIMIT 10;"
```

**Metrics and dashboards:**
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (admin/admin) → "ETL Pipeline Overview" dashboard

## Trade-offs and Decisions

**Why Kafka?** It decouples producers from consumers, allows for event replaying, and scales horizontally. For a local MVP, it could be replaced by a simple queue, but Kafka prepares the project for real-world volumes.

**Why Pydantic for validation?** It provides a declarative schema with clear error messages. Invalid events are automatically sent to the DLQ without stalling the pipeline.

**Idempotency via UNIQUE constraint:** Using `(symbol, timestamp_epoch)` ensures that re-processing Kafka events does not create duplicates in the database — eliminating the need for deduplication logic at the application level.

## Next Steps (Phase 2)

A separate project involving multi-agents and critical decision-making: autonomous agents that detect stock quote anomalies and make decisions based on configurable rules (e.g., fraud alerts, automatic stop-loss).
"""

with open("README_English.md", "w") as f:
    f.write(markdown_content)




Português Brasileiro (PT-Br):

# Real-time ETL Pipeline — Brapi + Kafka + PostgreSQL

Pipeline ETL em tempo real que ingere cotações de ações brasileiras da API Brapi, processa via Kafka e armazena no PostgreSQL, com observabilidade via Prometheus e Grafana.

O projeto serve como demonstração de habilidades em engenharia de dados clássica: mensageria, transformação, carga idempotente e monitoramento operacional — tudo reproduzível localmente via Docker Compose.

## Arquitetura

```
Brapi API
    │
    ▼
ingest_agent  ──► Kafka: stocks.raw
                        │
                        ▼
                  transform_agent ──► Kafka: stocks.curated ──► load_agent ──► PostgreSQL
                                 └──► Kafka: stocks.dlq

Prometheus ◄── scrape ── app:8000
    │
    ▼
Grafana (dashboards)
```

## Como Rodar

**Pré-requisitos:** Docker e Docker Compose instalados.

```bash
# 1. Copie as variáveis de ambiente
cp .env.example .env

# 2. Edite .env e preencha BRAPI_TOKEN com seu token em https://brapi.dev
nano .env

# 3. Suba o ambiente
docker compose up --build
```

## Fluxo de Dados

| Etapa | Componente | Descrição |
|-------|-----------|-----------|
| Ingestão | `ingest_agent` | Busca cotações na Brapi a cada 60s e publica em `stocks.raw` |
| Transformação | `transform_agent` | Valida schema com Pydantic; envia para `stocks.curated` ou `stocks.dlq` |
| Carga | `load_agent` | Consome `stocks.curated` e insere no PostgreSQL com idempotência |

## Validação

**Verificar eventos no Kafka:**
```bash
# Eventos brutos
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic stocks.raw --from-beginning

# Eventos curados
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic stocks.curated --from-beginning

# Dead Letter Queue
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic stocks.dlq --from-beginning
```

**Verificar dados no PostgreSQL:**
```bash
docker compose exec postgres psql -U etl -d etl_db \
  -c "SELECT symbol, price, currency, to_timestamp(timestamp_epoch) FROM stock_quotes ORDER BY inserted_at DESC LIMIT 10;"
```

**Métricas e dashboards:**
- Prometheus: http://localhost:9090
- Grafana: http://localhost:3000 (admin/admin) → dashboard "ETL Pipeline Overview"

## Trade-offs e Decisões

**Por que Kafka?** Desacopla produtores de consumidores, permite replay de eventos e escala horizontalmente. Para um MVP local, poderia ser substituído por uma fila simples, mas Kafka prepara o projeto para volumes reais.

**Por que Pydantic para validação?** Schema declarativo com mensagens de erro claras. Eventos inválidos vão automaticamente para a DLQ sem travar o pipeline.

**Idempotência via UNIQUE constraint:** `(symbol, timestamp_epoch)` garante que reprocessamento de eventos do Kafka não gere duplicatas no banco — sem precisar de lógica de deduplicação na aplicação.

## Próximos Passos (Fase 2)

Projeto separado com multiagentes e decisão crítica: agentes autônomos que detectam anomalias nas cotações e tomam decisões com base em regras configuráveis (ex: alertas de fraude, stop-loss automático).
