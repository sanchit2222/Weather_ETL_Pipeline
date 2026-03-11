# Weather ETL Pipeline

An end-to-end streaming data pipeline that fetches real-time weather data, streams it through Kafka, and stores it in PostgreSQL — all running in Docker.

```
OpenWeather API → Producer → Kafka (Redpanda) → Consumer → PostgreSQL
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Language | Python 3.11 |
| API Framework | FastAPI + Uvicorn |
| Message Broker | Redpanda (Kafka-compatible) |
| Serialization | Apache Avro + Schema Registry |
| Database | PostgreSQL + SQLAlchemy |
| Containerization | Docker + Docker Compose |
| Testing | pytest + pytest-asyncio |

---

## Project Structure

```
WeatherData/
├── producer/               # Fetches weather data → publishes to Kafka (port 8000)
│   ├── app/
│   │   ├── api/            # REST endpoints + API key auth
│   │   ├── config/         # Settings via environment variables
│   │   ├── schemas/        # Pydantic models for OpenWeather API response
│   │   └── services/       # WeatherClient, KafkaProducer, ProducerService
│   ├── tests/
│   ├── Dockerfile
│   └── requirements.txt
│
├── consumer/               # Reads from Kafka → transforms → stores in PostgreSQL (port 8001)
│   ├── app/
│   │   ├── api/            # REST endpoints + API key auth
│   │   ├── config/         # Settings via environment variables
│   │   ├── models/         # SQLAlchemy table definition
│   │   └── services/       # KafkaConsumer, Transformer, DBClient, ConsumerService
│   ├── tests/
│   ├── Dockerfile
│   └── requirements.txt
│
├── shared/
│   └── schemas/
│       ├── weather_raw.avsc        # Avro schema for raw Kafka messages
│       └── weather_processed.avsc  # Avro schema for transformed data
│
├── docker-compose.yml
├── .env.example
└── README.md
```

---

## Data Flow

1. **Producer** fetches weather from OpenWeather API for configured cities
2. Raw response is validated with Pydantic, flattened, and enriched with a UUID `event_id`
3. Message is Avro-serialized (validated against Schema Registry) and published to the `raw_weather` Kafka topic
4. **Consumer** polls Kafka, deserializes the Avro message
5. **Transformer** converts Kelvin → Celsius, Unix timestamps → ISO 8601, and derives `is_daytime` and `heat_index_c`
6. Processed record is written to PostgreSQL `weather_records` table
7. Kafka offset is committed only after successful DB write (no data loss on crash)
8. Processed data is queryable via the consumer's REST API

---

## Getting Started

### Prerequisites
- Docker Desktop

### Setup

**1. Clone the repository**
```bash
git clone https://github.com/sanchit2222/Weather_ETL_Pipeline.git
cd Weather_ETL_Pipeline
```

**2. Create your `.env` file**
```bash
cp .env.example .env
```

Open `.env` and fill in:
- `WEATHER_API_KEY` — get a free key at [openweathermap.org](https://openweathermap.org/api)
- `PRODUCER_API_KEY` — any secret string you choose
- `CONSUMER_API_KEY` — any secret string you choose
- `POSTGRES_PASSWORD` — any password you choose

**3. Start the pipeline**
```bash
docker compose up --build -d
```

All 5 services start in the correct order. The consumer waits for Kafka, Schema Registry, and PostgreSQL to be healthy before starting.

**4. Verify everything is running**
```bash
docker compose ps
```

---

## Usage

### Fetch weather manually

Fetch a single city:
```bash
curl -X POST http://localhost:8000/api/v1/fetch-weather \
  -H "X-API-Key: <your_producer_api_key>" \
  -H "Content-Type: application/json" \
  -d '{"city": "London"}'
```

Fetch all configured cities at once:
```bash
curl -X POST http://localhost:8000/api/v1/fetch-all \
  -H "X-API-Key: <your_producer_api_key>"
```

### Query stored records

Latest records across all cities:
```bash
curl "http://localhost:8001/api/v1/weather/latest?limit=10" \
  -H "X-API-Key: <your_consumer_api_key>"
```

Records for a specific city:
```bash
curl http://localhost:8001/api/v1/weather/city/Tokyo \
  -H "X-API-Key: <your_consumer_api_key>"
```

### Automatic scheduling

The producer automatically fetches all cities every 5 minutes (configurable via `FETCH_INTERVAL_S` in `.env`). No manual trigger needed.

### View logs

```bash
docker compose logs -f producer
docker compose logs -f consumer
```

### Stop the pipeline

```bash
docker compose down
```

Data persists in Docker named volumes. Use `docker compose down -v` to also delete stored data.

---

## API Reference

### Producer (port 8000)

| Method | Endpoint | Auth | Description |
|---|---|---|---|
| GET | `/health` | None | Health check |
| GET | `/api/v1/status` | Required | Producer status |
| POST | `/api/v1/fetch-weather` | Required | Fetch single city |
| POST | `/api/v1/fetch-all` | Required | Fetch all cities |

### Consumer (port 8001)

| Method | Endpoint | Auth | Description |
|---|---|---|---|
| GET | `/health` | None | Health + DB check |
| GET | `/api/v1/status` | Required | Consumer status |
| GET | `/api/v1/weather/latest` | Required | Latest records (all cities) |
| GET | `/api/v1/weather/city/{name}` | Required | Records for a city |

All protected endpoints require the `X-API-Key` header.

---

## Key Design Decisions

- **Avro + Schema Registry** — enforces a strict data contract between producer and consumer; malformed messages are rejected before reaching Kafka
- **Manual Kafka offset commit** — offset is committed only after a successful DB write, guaranteeing no data loss on crash
- **Idempotent consumer** — `UniqueConstraint` on `event_id` means Kafka message replays never create duplicate rows
- **Singleton connections** — Kafka producer, Kafka consumer, and DB client are singletons; expensive TCP connections are created once and reused
- **`asyncio.to_thread`** — the blocking Kafka consume loop runs on a thread pool so FastAPI's async event loop stays responsive
- **Separate API keys** — producer and consumer have independent keys; a valid producer key does not work on consumer endpoints
- **Timing-safe auth** — `secrets.compare_digest()` prevents timing attacks on API key comparison
- **Non-root containers** — all containers run as a non-root `appuser`

---

## Running Tests

```bash
# Producer tests
docker compose exec producer pytest

# Consumer tests
docker compose exec consumer pytest
```

Or locally (requires dependencies installed):
```bash
cd producer && pytest
cd consumer && pytest
```
