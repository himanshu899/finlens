# FinLens Market Data Service

A Spring Boot 3.4.x service for ingesting NSE (National Stock Exchange of India) market data.

## Stack

- **Java 21** with Spring Boot 3.4.x
- **PostgreSQL / TimescaleDB** for time-series storage
- **Apache Kafka** for event streaming
- **Flyway** for database migrations
- **WebFlux WebClient** for non-blocking HTTP calls to NSE

## Features

- EOD bhavcopy ingestion from NSE (OHLCV data)
- Symbol master synchronization
- Corporate actions ingestion (dividends, bonus, splits, etc.)
- Kafka event publishing for all ingested data
- Scheduled jobs (IST timezone)
- REST API for querying data

## API Endpoints

| Method | Path | Description |
|--------|------|-------------|
| GET | `/health` | Health check |
| GET | `/health/db` | Database connectivity check |
| GET | `/api/v1/symbols` | List symbols |
| GET | `/api/v1/symbols/{symbol}` | Get symbol details |
| GET | `/api/v1/ohlcv/{symbol}` | Get OHLCV data for a symbol |
| GET | `/api/v1/ohlcv` | List OHLCV by trade date |
| GET | `/api/v1/corporate-actions` | List corporate actions |
| POST | `/api/v1/ingest/eod` | Trigger EOD ingestion |
| POST | `/api/v1/ingest/symbols` | Trigger symbol sync |
| POST | `/api/v1/ingest/corporate-actions` | Trigger corporate actions ingestion |

## Building

```bash
mvn clean package -DskipTests
```

## Running

```bash
docker-compose up
```

## Migration Notes

This project was rewritten from Python (FastAPI + SQLAlchemy + APScheduler) to Java 21 + Spring Boot 3.4.x.

| Item | Before (Python) | After (Java) |
|------|----------------|-------------|
| Port | 8000 | **8080** |
| DB migrations | Alembic | **Flyway** |
| Kafka client | confluent-kafka | **spring-kafka** |
| HTTP client | httpx (async) | **WebFlux WebClient** |
| Scheduler | APScheduler | **@Scheduled** |
| Build | pip / pyproject.toml | **Maven (pom.xml)** |

## Configuration

Key environment variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `DATABASE_URL` | `jdbc:postgresql://localhost:5432/finlens` | PostgreSQL URL |
| `DB_USERNAME` | `finlens` | Database username |
| `DB_PASSWORD` | `finlens` | Database password |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka brokers |
| `NSE_BASE_URL` | `https://www.nseindia.com` | NSE website base URL |
