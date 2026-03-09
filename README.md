# AI-Powered Fraud & AML Detection System

An enterprise-grade, real-time fraud detection and Anti-Money Laundering (AML) compliance platform built with LangGraph multi-agent orchestration, Kafka event streaming, and human-in-the-loop review for critical cases.

---

## Overview

This system autonomously screens financial transactions as they arrive via Kafka, runs them through a pipeline of specialized AI agents, and produces risk scores, compliance cases, and Suspicious Activity Reports (SARs). When a transaction is flagged as **CRITICAL**, the workflow pauses and waits for a human analyst to review and make a final decision before proceeding — ensuring regulatory accountability without sacrificing automation speed.

### Key Capabilities

| Capability | Description |
|---|---|
| Real-time screening | Kafka-driven ingestion with at-least-once delivery |
| Multi-agent pipeline | 7 specialized LangGraph nodes working sequentially |
| Human-in-the-loop | Graph interrupts for CRITICAL cases, resumed via REST API |
| AML pattern detection | Structuring, layering, round-tripping, cash anomalies |
| LLM-enhanced analysis | GPT-4o used selectively (only when rule score ≥ 0.3) |
| SAR generation | Automated regulatory filing narrative for CRITICAL cases |
| Full observability | ELK Stack + LangSmith tracing + structured JSON logging |
| Append-only audit trail | Compliance-grade immutable event log |

---

## Architecture

### High-Level System Design

```
External Systems
      │
      ▼
[Kafka] raw-transactions topic
      │
      ▼
[AIOKafka Consumer] ─── deserializes & validates ───►
      │
      ▼
[LangGraph StateGraph] ──────────────────────────────────────────────────┐
  │                                                                       │
  ├─► [1] Transaction Screener   (velocity, amount, geolocation)         │
  │         │                                                             │
  ├─► [2] Entity Resolver        (KYC lookup, risk profile)              │
  │         │                                                             │
  ├─► [3] AML Detector           (patterns + conditional GPT-4o)        │
  │         │                                                             │
  ├─► [4] Risk Aggregator        (weighted composite score)              │
  │         │                                                             │
  │    [Conditional Router]                                              │
  │     ├── LOW  (<0.35)      → Auto-clear → Publish → END             │
  │     ├── MED/HIGH (0.35-0.79) → Case Manager → Publish → END        │
  │     └── CRITICAL (≥0.80)  → [INTERRUPT] ◄──────────────────────────┘
  │                                    │
  │                             [Human Analyst]
  │                          POST /api/v1/review/{thread_id}
  │                                    │
  ├─► [5] Human Review          (analyst decision recorded)
  │         │
  ├─► [6] SAR Generator         (regulatory narrative + filing metadata)
  │         │
  └─► [7] Publish Outcome       → Kafka alert topics
                                 → PostgreSQL persistence
                                 → ELK logging
```

### LangGraph Workflow (Detailed)

The core pipeline is a **StateGraph** with 7 agent nodes and conditional routing based on the composite risk score:

```
START
  ↓
transaction_screener  →  entity_resolver  →  aml_detector  →  risk_aggregator
                                                                     ↓
                                                          [route_by_risk router]
                                                         /           |          \
                                                      LOW        MED/HIGH    CRITICAL
                                                       ↓             ↓           ↓
                                                  auto_clear    case_manager  [INTERRUPT]
                                                       ↓             ↓           ↓
                                                  publish_out   publish_out  human_review
                                                       ↓             ↓           ↓
                                                      END           END      sar_generator
                                                                                 ↓
                                                                           publish_outcome
                                                                                 ↓
                                                                                END
```

---

## Agent Nodes

### 1. Transaction Screener
Performs deterministic rule-based checks on the raw transaction:
- **Velocity analysis**: Current transaction rate vs. 30-day baseline
- **Amount anomaly**: Standard deviation from user's historical average; Currency Transaction Report (CTR) threshold detection
- **Geolocation screening**: High-risk country pairs, impossible travel detection

### 2. Entity Resolver
Looks up KYC and risk profiles for all parties:
- **KYC status**: `VERIFIED`, `PENDING`, `FAILED`, `ENHANCED_DD`
- **Risk tier**: `LOW`, `MEDIUM`, `HIGH`, `PEP`, `SANCTIONED`
- **Historical scoring**: Rolling 90-day risk score
- **Sanctions matching**: OFAC, EU consolidated list checks

### 3. AML Detector
Identifies money laundering patterns using rules, then optionally GPT-4o:
| Pattern | Detection Logic |
|---|---|
| **Structuring (Smurfing)** | 3+ sub-$10,000 deposits within 72 hours |
| **Layering** | Rapid account hopping (recursive DB traversal) |
| **Round-tripping** | Funds that leave and return to origin account |
| **Cash intensity** | Unusual cash transaction anomalies |
| **LLM narrative** | GPT-4o analysis triggered only when rule score ≥ 0.3 |

> **Cost optimization**: GPT-4o is never called for clean transactions. This dramatically reduces API costs while preserving LLM value for complex cases.

### 4. Risk Aggregator
Produces a deterministic weighted composite score — **no LLM involvement** for full auditability:

| Signal | Weight |
|---|---|
| Velocity score | 0.25 |
| Amount score | 0.15 |
| Geo score | 0.10 |
| Entity score | 0.20 |
| AML score | 0.30 |

**Risk levels and thresholds:**

| Level | Score Range | Action |
|---|---|---|
| LOW | < 0.35 | Auto-clear |
| MEDIUM | 0.35 – 0.59 | Flag, create case |
| HIGH | 0.60 – 0.79 | Flag, create case |
| CRITICAL | ≥ 0.80 | Interrupt for human review |

**Override rules** (bypass scoring):
- Sanctions flag → CRITICAL (always)
- Failed KYC → minimum HIGH
- PEP + AML pattern → CRITICAL

### 5. Human Review
Graph execution **interrupts** here for CRITICAL cases. State is persisted to PostgreSQL via LangGraph's `AsyncPostgresSaver`. The workflow resumes only when an analyst submits a decision via the REST API with one of:
- `APPROVE` — Transaction cleared
- `BLOCK` — Transaction blocked
- `ESCALATE` — Escalated to senior review / law enforcement

### 6. SAR Generator
Generates a Suspicious Activity Report for CRITICAL cases:
- Subject information summary
- Transaction narrative (plain language)
- Filing metadata (timestamps, case references, agent decisions)

### 7. Publish Outcome
Publishes final disposition to Kafka topics and persists to PostgreSQL.

---

## Project Structure

```
ai-automation-finance/
└── fraud-aml-detection/
    ├── main.py                      # Application entry point
    ├── requirements.txt             # Python dependencies
    ├── Dockerfile                   # Container definition
    ├── docker-compose.yml           # Full infrastructure stack
    ├── .env.example                 # Configuration template
    ├── pytest.ini                   # Test configuration
    │
    ├── src/
    │   ├── config/
    │   │   └── settings.py          # Pydantic settings (env-driven)
    │   ├── api/
    │   │   ├── app.py               # FastAPI factory
    │   │   └── routes/
    │   │       ├── health.py        # GET /health
    │   │       └── review.py        # POST /api/v1/review/{thread_id}
    │   ├── graph/
    │   │   ├── state.py             # FraudAMLState TypedDict (master schema)
    │   │   ├── builder.py           # StateGraph construction + compilation
    │   │   ├── router.py            # Conditional routing logic
    │   │   └── checkpointer.py      # AsyncPostgresSaver setup
    │   ├── agents/                  # LangGraph node functions
    │   │   ├── transaction_screener.py
    │   │   ├── entity_resolver.py
    │   │   ├── aml_detector.py
    │   │   ├── risk_aggregator.py
    │   │   ├── case_manager.py
    │   │   ├── human_review.py
    │   │   └── sar_generator.py
    │   ├── db/
    │   │   ├── models.py            # SQLAlchemy ORM models
    │   │   ├── session.py           # Async session factory
    │   │   ├── repositories/        # Data access layer
    │   │   │   ├── transaction_repo.py
    │   │   │   ├── entity_repo.py
    │   │   │   ├── case_repo.py
    │   │   │   ├── alert_repo.py
    │   │   │   └── audit_repo.py
    │   │   └── migrations/          # Alembic migration files
    │   ├── kafka/
    │   │   ├── consumer.py          # AIOKafka consumer loop
    │   │   ├── producer.py          # Alert event producer
    │   │   ├── topics.py            # Topic name constants
    │   │   └── serializers.py       # Message encode/decode
    │   └── elk/
    │       └── logger.py            # JSON structured logger
    │
    ├── scripts/
    │   ├── bootstrap_db.py          # Schema creation
    │   ├── seed_entities.py         # Load test KYC entities
    │   └── send_test_transaction.py # Generate test Kafka events
    │
    ├── infra/
    │   └── logstash/
    │       ├── logstash.yml
    │       └── pipeline/
    │           └── fraud-aml.conf   # Kafka → Elasticsearch pipeline
    │
    └── tests/
        ├── conftest.py              # Shared fixtures
        ├── unit/
        │   ├── test_state.py
        │   ├── test_router.py
        │   └── test_risk_aggregator.py
        ├── integration/
        │   └── test_graph_flow.py
        └── evaluation/
            └── langsmith_eval.py    # LangSmith LLM evaluation
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| **Language** | Python 3.12 |
| **Agent Orchestration** | LangGraph (StateGraph with interrupts) |
| **LLM** | OpenAI GPT-4o via LangChain |
| **Web Framework** | FastAPI + Uvicorn |
| **Message Streaming** | Apache Kafka (AIOKafka async client) |
| **Database** | PostgreSQL 16 (SQLAlchemy 2.0 async + Alembic) |
| **State Persistence** | LangGraph AsyncPostgresSaver |
| **Observability** | ELK Stack (Elasticsearch + Logstash + Kibana) |
| **LLM Tracing** | LangSmith |
| **Containerization** | Docker + Docker Compose |
| **Testing** | pytest + pytest-asyncio + testcontainers |

---

## Database Schema

Five core tables power the persistence layer:

| Table | Purpose |
|---|---|
| `transactions` | Raw events, risk signals (JSONB), final score/disposition |
| `entities` | Customer & merchant KYC profiles, risk tiers, PEP/sanctions flags |
| `cases` | Case lifecycle tracking with SLA deadlines |
| `alerts` | Individual alert records linked to cases and transactions |
| `audit_log` | **Append-only** compliance event trail (never updated or deleted) |

LangGraph additionally auto-creates `langgraph_checkpoint_blobs` and `langgraph_checkpoint_writes` for workflow state persistence.

---

## Kafka Topics

| Topic | Direction | Description |
|---|---|---|
| `raw-transactions` | Inbound | Transaction events from external systems |
| `fraud-alerts` | Outbound | Fraud detection results |
| `aml-alerts` | Outbound | AML pattern match alerts |
| `case-updates` | Outbound | Case status change events |

---

## API Reference

### Health Check
```
GET /health
```
Returns application and dependency health status.

### Submit Human Review Decision
```
POST /api/v1/review/{thread_id}
Content-Type: application/json

{
  "decision": "APPROVE" | "BLOCK" | "ESCALATE",
  "reviewer_id": "analyst-001",
  "notes": "Optional analyst notes"
}
```
Resumes a CRITICAL case that is waiting for human review. `thread_id` is the LangGraph thread ID (same as `transaction_id`).

### List Pending Reviews
```
GET /api/v1/review/pending
```
Returns all CRITICAL cases currently interrupted and awaiting analyst decision.

---

## Getting Started

### Prerequisites
- Docker & Docker Compose
- Python 3.12 (for local development)
- OpenAI API key
- LangSmith API key (optional, for tracing)

### 1. Configure Environment

```bash
cd fraud-aml-detection
cp .env.example .env
# Edit .env and fill in your API keys
```

Key variables to set:

| Variable | Description |
|---|---|
| `OPENAI_API_KEY` | OpenAI API key for GPT-4o |
| `LANGCHAIN_API_KEY` | LangSmith API key (tracing) |
| `POSTGRES_URL` | SQLAlchemy async connection string |
| `POSTGRES_CHECKPOINT_URL` | LangGraph checkpointer connection string |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address |
| `ELASTICSEARCH_URL` | Elasticsearch endpoint |

### 2. Start Infrastructure

```bash
docker-compose up -d
```

This starts: PostgreSQL, Kafka + Zookeeper, Kafka UI, Elasticsearch, Logstash, Kibana, and the application.

### 3. Initialize Database

```bash
python scripts/bootstrap_db.py   # Create schema
python scripts/seed_entities.py  # Load sample KYC data
```

### 4. Run the Application

```bash
# Via Docker (recommended)
docker-compose up fraud-aml-app

# Or locally
pip install -r requirements.txt
python main.py
```

The application starts:
- FastAPI server on `http://localhost:8000`
- Kafka consumer listening on `raw-transactions`

### 5. Send a Test Transaction

```bash
python scripts/send_test_transaction.py
```

### 6. View Logs & Dashboards

| Service | URL |
|---|---|
| FastAPI docs | http://localhost:8000/docs |
| Kafka UI | http://localhost:8080 |
| Kibana | http://localhost:5601 |
| LangSmith | https://smith.langchain.com |

---

## Running Tests

```bash
# All tests
pytest

# Unit tests only
pytest tests/unit/

# Integration tests (requires Docker)
pytest tests/integration/

# LangSmith evaluation
python tests/evaluation/langsmith_eval.py
```

---

## Startup Sequence

When `python main.py` is executed:

1. Load settings from environment (Pydantic)
2. Initialize async PostgreSQL engine + session factory
3. Create `AsyncPostgresSaver` for LangGraph state checkpointing
4. Compile the `StateGraph` with 7 nodes and conditional routing
5. Start `AIOKafkaProducer` for outbound alerts
6. Build FastAPI app and attach the graph runner
7. Start `AIOKafkaConsumer` subscribed to `raw-transactions`
8. Run server + consumer concurrently via `asyncio.gather()`
9. Graceful shutdown on `SIGINT` / `SIGTERM`

---

## Design Decisions

### Why LangGraph?
LangGraph's `interrupt` primitive is the key enabler for human-in-the-loop. When a CRITICAL transaction is detected, the graph pauses execution, serializes full state to PostgreSQL, and waits. When the analyst submits a decision via the REST API, the graph resumes exactly where it left off using `Command(resume=decision)`. No polling, no custom state machines.

### Why deterministic risk aggregation?
The `risk_aggregator` node intentionally avoids LLM calls. Risk scores used for regulatory decisions must be explainable and reproducible. A fixed weighted formula produces the same result every time, making it auditable and defensible to regulators.

### Why selective LLM usage?
GPT-4o is expensive. Calling it on every transaction would be cost-prohibitive at scale. The system only invokes the LLM in `aml_detector` when the rule-based AML score exceeds 0.3 — meaning the transaction already shows suspicious signals and the LLM narrative adds genuine value.

### Why Kafka at-least-once delivery?
The consumer only commits offsets after the graph fully completes. If the application crashes mid-processing, the transaction is redelivered and reprocessed. This ensures no transaction is silently dropped, which is a hard compliance requirement.

### Why append-only audit log?
Financial regulators require a complete, tamper-proof record of all decisions. The `audit_log` table is designed to never have rows updated or deleted — only inserted. This creates an immutable chain of custody for every action taken on every transaction.

---

## Compliance Notes

- **SAR Filing**: Suspicious Activity Reports are generated for all CRITICAL cases after human review.
- **Audit Trail**: Every state transition is logged to the append-only `audit_log` table.
- **KYC Integration**: Entity resolver checks KYC status against internal profiles and sanctions lists (OFAC, EU consolidated).
- **CTR Threshold**: Transactions above the currency transaction reporting threshold ($10,000 USD equivalent) trigger enhanced screening.

---

## License

This project is intended for internal use by financial compliance and fraud operations teams.
