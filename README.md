# finlens

**Open-source performance attribution & risk intelligence platform for Indian markets**

---

## Roadmap

| # | Module | Key Techniques | Status |
|---|--------|---------------|--------|
| 01 | **Market data foundation** | TimescaleDB hypertables, Kafka producers, REST polling | ✅ Done |
| 02 | Portfolio service + Zerodha OAuth | OAuth2 + PKCE, adapter pattern, idempotency, token refresh | 🔜 |
| 03 | Brinson attribution engine | CQRS, ClickHouse, columnar queries, event sourcing | 🔜 |
| 04 | VaR / CVaR / drawdown engine | Monte Carlo, cache-aside, vectorized math, Redis TTL | 🔜 |
| 05 | Kafka real-time tick pipeline | Kafka streams, consumer groups, DLQ, WebSocket mgmt | 🔜 |
| 06 | Greeks engine (F&O) | Black-Scholes, stream processing, stateful consumers | 🔜 |
| 07 | Fama-French factor model (India) | OLS regression, rolling windows, batch jobs | 🔜 |
| 08 | AI narrative engine | Claude tool use, pgvector RAG, prompt versioning | 🔜 |
| 09 | Anomaly detection + AI agent | Isolation Forest, LSTM, agent loop, immutable audit | 🔜 |
| 10 | Auth, multi-tenancy, hardening | RBAC, RLS, argon2, chaos engineering, OpenTelemetry | 🔜 |

---

## Module 01 – Market Data Foundation

### Architecture

```
NSE REST API
    │  (polling via httpx + retry/back-off)
    ▼
EODIngestionPipeline / SymbolSyncJob / CorporateActionsJob
    │                           │
    ▼                           ▼
TimescaleDB (ohlcv_daily hypertable)    Kafka topics
  symbol_master                          market.nse.ohlcv
  corporate_actions                      market.nse.symbol_master
                                         market.nse.corporate_actions
    │
    ▼
FastAPI REST service  (/api/v1/…)
```

### Services

| Service | Description |
|---------|-------------|
| `timescaledb` | PostgreSQL 16 + TimescaleDB extension (port 5432) |
| `kafka` + `zookeeper` | Confluent Kafka 7.6 (port 9092) |
| `kafka-ui` | Provectus Kafka UI (port 8080) |
| `market-data` | FastAPI service (port 8000) |

### Database Schema

#### `ohlcv_daily` (TimescaleDB hypertable, partitioned on `trade_date`)

| Column | Type | Notes |
|--------|------|-------|
| symbol | VARCHAR(20) | NSE ticker |
| trade_date | DATE | PK; hypertable time dimension |
| open / high / low / close | NUMERIC(18,4) | OHLC prices |
| volume | BIGINT | Total traded quantity |
| traded_value | NUMERIC(24,4) | Total traded value in INR |
| isin | VARCHAR(12) | ISIN for cross-referencing |
| number_of_trades | BIGINT | |
| deliverable_volume | BIGINT | Delivery quantity |
| delivery_pct | NUMERIC(6,2) | Delivery % |
| ingested_at | TIMESTAMPTZ | Auto-set on write |

Chunk interval: **1 month**.
Compression: enabled after 7 days (columnar, segmented by `symbol`, ordered by `trade_date DESC`).

#### `symbol_master`

Reference table for every NSE-listed instrument including sector, ISIN, listing date, and index membership flags (Nifty 50 / 100 / 500).

#### `corporate_actions`

Dividends, bonuses, splits, rights, mergers, demergers, and name-changes with ex-date, record-date, and parsed ratio / dividend-amount fields.

### Kafka Topics

| Topic | Key | Value |
|-------|-----|-------|
| `market.nse.ohlcv` | Symbol | JSON `OHLCVEvent` |
| `market.nse.symbol_master` | Symbol | JSON `SymbolMasterEvent` |
| `market.nse.corporate_actions` | Symbol | JSON `CorporateActionEvent` |

All producers use idempotent delivery (`enable.idempotence=true`) + Snappy compression.

### Scheduled Jobs (APScheduler, IST timezone)

| Job | Cron | Description |
|-----|------|-------------|
| EOD bhavcopy ingestion | `30 18 * * 1-5` | Downloads NSE EOD CSV, upserts OHLCV |
| Symbol master sync | `0 8 * * 1-5` | Refreshes symbol reference + index flags |
| Corporate actions | `0 9 * * 1-5` | 30-day rolling window of corporate actions |

### REST API

Base path: `/api/v1`

| Method | Path | Description |
|--------|------|-------------|
| GET | `/health` | Liveness probe |
| GET | `/health/db` | DB connectivity check |
| GET | `/api/v1/symbols` | List symbol master (paginated) |
| GET | `/api/v1/symbols/{symbol}` | Single symbol details |
| GET | `/api/v1/ohlcv/{symbol}` | OHLCV history (from_date, to_date) |
| GET | `/api/v1/ohlcv` | All OHLCV bars for a trade_date |
| GET | `/api/v1/corporate-actions` | Corporate actions with filters |
| POST | `/api/v1/ingest/eod` | Manual EOD ingest trigger |
| POST | `/api/v1/ingest/symbols` | Manual symbol sync trigger |
| POST | `/api/v1/ingest/corporate-actions` | Manual corporate actions trigger |

Interactive docs: `http://localhost:8000/docs`

---

## Getting Started

### Prerequisites

- Docker & Docker Compose v2
- Python 3.11+ (for local development)

### 1 – Start infrastructure

```bash
docker compose up -d timescaledb zookeeper kafka kafka-ui
```

### 2 – Run database migrations

```bash
# Install Python dependencies
pip install -e ".[dev]"

# Run Alembic migrations + TimescaleDB hypertable setup
alembic upgrade head
```

### 3 – Start the service

```bash
uvicorn market_data.main:app --reload --port 8000
```

Or start everything with Docker Compose:

```bash
docker compose up --build
```

### 4 – Trigger an ingestion

```bash
# EOD bhavcopy for a specific date
curl -X POST "http://localhost:8000/api/v1/ingest/eod?trade_date=2024-03-15"

# Symbol master sync
curl -X POST "http://localhost:8000/api/v1/ingest/symbols"

# Corporate actions (last 30 days)
curl -X POST "http://localhost:8000/api/v1/ingest/corporate-actions?lookback_days=30"
```

---

## Development

### Run tests

```bash
pytest tests/ -q
```

### Lint

```bash
ruff check market_data/ tests/
```

### Type-check

```bash
mypy market_data/
```

### Environment variables

| Variable | Default | Description |
|----------|---------|-------------|
| `DATABASE_URL` | `postgresql+psycopg2://finlens:finlens@localhost:5432/finlens` | Sync DB URL |
| `ASYNC_DATABASE_URL` | `postgresql+asyncpg://finlens:finlens@localhost:5432/finlens` | Async DB URL |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka brokers |
| `APP_ENV` | `development` | `development` or `production` |
| `LOG_LEVEL` | `INFO` | Python log level |
| `NSE_RATE_LIMIT_RPS` | `2.0` | NSE API requests/second |

---

## Project Structure

```
finlens/
├── market_data/
│   ├── config.py                   # Pydantic settings
│   ├── main.py                     # FastAPI app factory
│   ├── models/
│   │   ├── ohlcv.py                # OHLCVDaily ORM model
│   │   ├── symbol_master.py        # SymbolMaster ORM model
│   │   └── corporate_actions.py    # CorporateAction ORM model
│   ├── db/
│   │   ├── session.py              # Sync + async SQLAlchemy engines
│   │   └── hypertables.py          # TimescaleDB hypertable helpers
│   ├── ingestion/
│   │   ├── nse_client.py           # NSE REST client (rate-limit + retry)
│   │   ├── eod_ingestion.py        # EOD bhavcopy pipeline
│   │   ├── symbol_sync.py          # Symbol master sync job
│   │   └── corporate_actions_ingestion.py
│   ├── kafka_producers/
│   │   ├── producer.py             # OHLCVProducer, SymbolProducer, CorporateActionsProducer
│   │   └── schemas.py              # Event dataclasses + JSON serialisation
│   ├── api/routes/
│   │   ├── health.py
│   │   ├── symbols.py
│   │   ├── ohlcv.py
│   │   ├── corporate_actions.py
│   │   └── ingest.py               # Manual trigger endpoints
│   └── scheduler/
│       └── jobs.py                 # APScheduler job definitions
├── alembic/
│   ├── env.py
│   └── versions/001_initial_schema.py
├── tests/
│   ├── conftest.py
│   ├── test_nse_client.py
│   ├── test_eod_ingestion.py
│   ├── test_symbol_sync.py
│   ├── test_corporate_actions.py
│   ├── test_kafka_producer.py
│   └── test_api.py
├── docker-compose.yml
├── Dockerfile
├── alembic.ini
└── pyproject.toml
```
