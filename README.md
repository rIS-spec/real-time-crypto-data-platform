# Real-Time Crypto Data Platform

An end-to-end streaming data-engineering platform: it ingests live cryptocurrency prices, streams them through Kafka, processes them with Spark Structured Streaming, stores them idempotently in PostgreSQL, and serves them through a rate-limited API and a dashboard. It ships with automated tests, chaos/failure tests and measured benchmarks.

> **Scope note:** Everything runs on a single machine with Docker Compose (one Kafka broker, one Spark consumer). Numbers in this README are measured on that setup and are **not** production-scale claims.

| | |
|---|---|
| **Live demo (UI)** | `<LIVE_UI_URL>` (demo mode, see [Live Demo](#live-demo)) |
| **Live API docs** | `<LIVE_API_URL>/docs` |
| **Demo video** | `<VIDEO_URL>` |
| **CI** | `<GitHub Actions badge, add after CI is green>` |

---

## Table of Contents

1. [Highlights](#highlights)
2. [Architecture](#architecture)
3. [Tech Stack](#tech-stack)
4. [Services and Ports](#services-and-ports)
5. [Verified Results](#verified-results)
6. [How Reliability Is Achieved](#how-reliability-is-achieved)
7. [Quick Start](#quick-start)
8. [Reproduce the Tests and Benchmarks](#reproduce-the-tests-and-benchmarks)
9. [API](#api)
10. [Project Structure](#project-structure)
11. [Design Decisions](#design-decisions)
12. [Known Limitations](#known-limitations)
13. [Roadmap](#roadmap)
14. [Lessons Learned](#lessons-learned)
15. [Live Demo](#live-demo)
16. [Author](#author)

---

## Highlights

- **Streaming pipeline:** CoinGecko → Kafka → Spark Structured Streaming → PostgreSQL.
- **Fault tolerance:** dead-letter queue (DLQ) for bad messages, idempotent database writes, and a real `docker kill` chaos test (5/5 runs passed, 0 duplicates).
- **Measured performance:** ~2,200 events/sec Kafka replay with 0 failed sends and 0 Spark lag, ~104 ms p95 end-to-end latency (definition below).
- **Production-style API:** FastAPI with authentication, sliding-window rate limiting, Redis caching and Prometheus metrics.
- **Orchestration and UI:** Airflow DAGs, Kafka UI and a Streamlit dashboard.
- **Quality gates:** 36 automated tests (59% coverage) and Ruff linting.
- **ML experiment:** anomaly-detection benchmark comparing a z-score baseline with LOF and Isolation Forest, with honest results.
- **Reproducible:** one `docker compose up`, plus scripts for every number in this README.

---

## Architecture

```mermaid
flowchart LR
    A[CoinGecko API] --> B[Kafka Producer]
    B --> C[(Kafka topic<br/>crypto-events<br/>3 partitions)]
    C --> D[Spark Structured Streaming<br/>ForeachBatch + JDBC]
    C -. invalid messages .-> X[(DLQ topic<br/>crypto-events-dlq)]
    D --> E[(PostgreSQL<br/>crypto_events)]
    F[Backfill script] --> E
    E --> G[FastAPI<br/>/api/v1/markets]
    R[(Redis cache)] <--> G
    G --> H[Streamlit Dashboard]
    G --> P[Prometheus /metrics]
    I[Airflow DAGs] --> E
    J[ML anomaly detection] --> E
```

**Data path in plain words**

1. The producer fetches prices from CoinGecko and publishes events to Kafka.
2. Spark reads the topic, validates and transforms each micro-batch, and writes it to PostgreSQL.
3. Invalid messages go to a separate DLQ topic and do not stop good messages.
4. The API reads from PostgreSQL (with Redis caching) and exposes metrics to Prometheus.
5. The dashboard and ML evaluation read the stored data.

---

## Tech Stack

| Layer | Technology | Role |
|---|---|---|
| Source | CoinGecko API | Live prices for 5 coins (bitcoin, ethereum, solana, dogecoin, ripple) |
| Streaming | Apache Kafka + Zookeeper | Durable event log, buffering, decoupling |
| Processing | Spark Structured Streaming (PySpark) | Micro-batch processing, JDBC writes (`postgresql:42.7.3` driver) |
| Storage | PostgreSQL | Persistent events, unique `event_id` for idempotency |
| API | FastAPI, Pydantic | Typed REST API, auth, rate limiting |
| Cache | Redis | Response caching |
| Monitoring | Prometheus | Scrapes API `/metrics` |
| Orchestration | Apache Airflow | Scheduling, retries, run history |
| UI | Streamlit, Kafka UI | Dashboard and topic inspection |
| ML | scikit-learn | Z-score baseline, LOF, Isolation Forest |
| Quality | pytest, pytest-cov, Ruff | Tests, coverage, lint |
| Packaging | Docker Compose | 10-service local stack |

---

## Services and Ports

| Service | Container | Port |
|---|---|---|
| PostgreSQL | `postgres_db` | 5432 |
| Zookeeper | `zookeeper` | 2181 |
| Kafka broker | `kafka_broker` | 9092 |
| Spark consumer | `spark_consumer` | n/a |
| FastAPI | `fastapi` | 8000 (`/docs`, `/metrics`, `/api/v1/markets`) |
| Prometheus | `prometheus` | 9090 |
| Redis | `redis_cache` | 6379 |
| Airflow | `airflow` | 8080 |
| Kafka UI | `kafka_ui` | 8090 |
| Streamlit | `streamlit_dashboard` | 8501 |

Kafka topics: `crypto-events` (3 partitions) and `crypto-events-dlq` (1 partition).

---

## Verified Results

**Test environment:** Windows 11, Docker Desktop, Python 3.12.4, 10-service Docker Compose stack, single Kafka broker, single node.
Hardware: `<CPU model, cores, RAM, Docker memory limit>`.

### Quality and reliability

| Check | Command | Result |
|---|---|---|
| Lint | `ruff check api_service kafka_service ml_models dashboard benchmarks warehouse scripts tests` | All checks passed |
| Unit tests + coverage | `pytest --cov=api_service --cov=kafka_service --cov=ml_models --cov=warehouse --cov=scripts --cov-report=term-missing` | **36 passed** (23.96 s), **59% total coverage** |
| DLQ routing (live) | `python -m scripts.dlq_test --mode live` | 2 valid sent, **3 invalid routed to DLQ**, passed |
| Idempotency (live) | `python -m scripts.idempotency_test --mode live` | Rows after run 1: 2, after run 2: 2, **delta 0**, passed |
| Simulated crash recovery | `python -m scripts.failure_recovery_demo --total 1000 --crash-after 600` | 1000/1000 recovered, 2 DB rollbacks, 5 duplicates prevented, **0 duplicates** |
| Real `docker kill` chaos test | `python -m scripts.chaos_kill_test --runs 5 --container spark_consumer` | **5/5 passed**; each restart kept 10,381 rows = 10,381 unique `event_id`s (**0 duplicates**) |

Coverage by module (highest): `schemas.py` 100%, `evaluate.py` 93%, `failure_recovery_demo.py` 91%, `auth.py` 88%, `config.py` 87%, `features.py` 87%, `cache.py` 83%, `medallion.py` 82%.

### Throughput and latency

| Benchmark | Result |
|---|---|
| Kafka replay, 10,000 events | **2,201.89 events/sec** (10,000 sent, 0 failed, 4.542 s). Spark drained all partitions (0: 2000, 1: 4000, 2: 4002) to `avgOffsetsBehindLatest: 0.0` |
| End-to-end latency (`processed_at - fetched_at`, 423-row sample) | **p50 82.47 ms, p95 104.40 ms, p99 107.88 ms**, max 141.17 ms |
| API burst test (`/api/v1/markets`, 200 requests, 10 concurrent) | 150.49 RPS, p50 37.67 ms, p95 91.04 ms, p99 532.20 ms. 120 requests served HTTP 200, 80 rejected by the rate limiter (`RATE_LIMIT_PER_MINUTE=120`) |

**How to read these numbers**

- **Latency definition:** time from `fetched_at` (when the event was fetched) to `processed_at` (when Spark wrote it). Both values come from the same machine, so there is no clock skew. It does not include the time before the fetch.
- **Throughput** is the producer-side send rate. It is measured on one laptop, in Docker, with one broker. It is not a production figure.
- **API test:** the 150 RPS includes the 80 requests rejected by the rate limiter, so it is not clean serving throughput. Only the 120 served requests measure real serving.
- **Partition skew:** the 2000 / 4000 / 4002 split is uneven because the partition key is the coin ID and there are only 5 coins, so keys hash unevenly across 3 partitions.

### ML anomaly-detection benchmark

Run with `python -m ml_models.evaluate` on a **synthetic random walk** (219 train, 91 test samples, 6 injected spikes).

| Model | Precision | Recall | F1 | TP / FP / FN | Latency (ms) |
|---|---:|---:|---:|:---:|---:|
| Rolling z-score baseline | 0.5455 | 1.0000 | **0.7059** | 6 / 5 / 0 | 0.355 |
| Local Outlier Factor | 0.2857 | 1.0000 | 0.4444 | 6 / 15 / 0 | 5.599 |
| Isolation Forest (stationary features) | 0.1463 | 1.0000 | 0.2553 | 6 / 35 / 0 | 6.163 |
| Isolation Forest (all features incl. raw price) | 0.1071 | 1.0000 | 0.1935 | 6 / 50 / 0 | 13.153 |

The z-score baseline wins because the injected anomalies are simple spikes, which is exactly what z-score detects. This benchmark compares latency and the effect of stationary features (false positives fell from 50 to 35). It does **not** claim production prediction accuracy. Real-data evaluation is on the roadmap.

---

## How Reliability Is Achieved

```mermaid
flowchart TD
    M[Kafka message] --> V{Valid schema?}
    V -- no --> DLQ[Send to crypto-events-dlq]
    V -- yes --> W[Write micro-batch to PostgreSQL]
    W --> U{event_id already exists?}
    U -- yes --> S[Skip, no duplicate]
    U -- no --> I[Insert row]
    W -- DB error --> RB[Rollback and retry]
```

- **Dead-letter queue:** malformed events are routed to `crypto-events-dlq`, so one bad message never blocks the stream.
- **Idempotent writes:** the unique `event_id` means replaying or re-processing the same event does not create a duplicate row. The idempotency test and the chaos test verify this.
- **Transaction handling:** a failed database operation is rolled back before retrying.
- **Producer settings:** `acks=all` and retries enabled.
- **Restart safety:** the Spark consumer was killed with `docker kill` 5 times; the row count and unique-ID count stayed equal each time.

> The design is at-least-once delivery plus an idempotent sink. It is **not** a formal end-to-end exactly-once guarantee. The chaos test shows 0 duplicates; it compares rows to unique IDs, not to the number of events produced.

---

## Quick Start

**Prerequisites:** Docker Desktop, Python 3.12+, Git.

```bash
# 1. Clone
git clone https://github.com/rIS-spec/real-time-crypto-data-platform.git
cd real-time-crypto-data-platform

# 2. Configure (never commit .env)
cp .env.example .env        # Windows: copy .env.example .env
# edit .env: database credentials, Kafka settings, API key/secret

# 3. Start the full stack (10 services)
docker compose up -d
docker compose ps

# 4. (Optional) load historical data
python backfill.py --days 3

# 5. Publish live events
python -m kafka_service.producer
```

Then open:

| What | URL |
|---|---|
| API docs | http://localhost:8000/docs |
| Markets endpoint | http://localhost:8000/api/v1/markets |
| Metrics | http://localhost:8000/metrics |
| Dashboard | http://localhost:8501 |
| Kafka UI | http://localhost:8090 |
| Airflow | http://localhost:8080 |
| Prometheus | http://localhost:9090 |

For local development outside Docker:

```bash
python -m venv venv
venv\Scripts\activate          # macOS/Linux: source venv/bin/activate
pip install -r requirements.txt
```

---

## Reproduce the Tests and Benchmarks

```bash
# Lint
ruff check api_service kafka_service ml_models dashboard benchmarks warehouse scripts tests

# Unit tests + coverage
pytest --cov=api_service --cov=kafka_service --cov=ml_models --cov=warehouse --cov=scripts --cov-report=term-missing

# Reliability
python -m scripts.dlq_test --mode live
python -m scripts.idempotency_test --mode live
python -m scripts.failure_recovery_demo --total 1000 --crash-after 600
python -m scripts.chaos_kill_test --runs 5 --container spark_consumer

# ML benchmark
python -m ml_models.evaluate
```

Throughput and latency commands: see `benchmarks/` (`<exact replay and latency commands>`). Result files: `benchmarks/results/` (`<add after committing JSON outputs>`).

---

## API

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/api/v1/markets` | Latest market data for all tracked coins |
| GET | `/metrics` | Prometheus metrics |
| GET | `/docs` | Interactive OpenAPI documentation |

Features: authentication (`auth.py`), sliding-window rate limiting (default 120 requests/minute, configurable with `RATE_LIMIT_PER_MINUTE`), Redis response caching, Pydantic validation.

---

## Project Structure

```text
real-time-crypto-data-platform/
├── api_service/      # FastAPI app: auth, cache, config, schemas
├── kafka_service/    # producer, topics, consumer/Spark sink
├── ml_models/        # features, anomaly models, evaluate.py
├── warehouse/        # medallion-style data layers
├── dashboard/        # Streamlit app
├── benchmarks/       # throughput and latency scripts
├── scripts/          # dlq_test, idempotency_test, failure_recovery_demo, chaos_kill_test
├── tests/            # pytest suite
├── backfill.py       # historical data loader
├── docker-compose.yml
├── .env.example
└── README.md
```

(Adjust folder and file names to match the repository exactly.)

---

## Design Decisions

**Why Kafka instead of writing straight to PostgreSQL?**
Durability (events can be replayed), buffering (producer and consumer speeds can differ), and decoupling (more consumers can read the same stream later).

**Why Kafka instead of RabbitMQ?**
This is an event-stream workload, not a task queue. Kafka keeps events for replay, supports independent consumer groups, and integrates directly with Spark. RabbitMQ is a better fit for job queues.

**Why Spark Structured Streaming?**
Micro-batch processing with a clean path to scale-out, and it handles recovery through checkpoints.

**Why PostgreSQL?**
Transactions, a unique constraint for idempotency, and strong SQL for analytics.

**Why Redis and Prometheus?**
Redis reduces repeated database reads for hot endpoints. Prometheus gives measurable API metrics instead of guessing.

**Kafka ordering:** Kafka guarantees order only within a partition. Events are keyed by coin ID, so events for the same coin stay ordered.

---

## Known Limitations

- Single node, single broker, Docker on a laptop. No replication or multi-broker failure testing yet.
- Throughput is producer-side. Latency was measured on a 423-row sample.
- Partition skew (2000 / 4000 / 4002) due to only 5 coin keys.
- Coverage is 59%. Spark glue code and streaming entry points are the main uncovered areas.
- The chaos test covers Spark consumer failures only, not Kafka or PostgreSQL failures.
- The ML benchmark uses synthetic data.
- The FastAPI container healthcheck needs fixing (`curl` is not installed in `python:3.11-slim`; use Python `urllib.request`).
- The earlier AWS EC2 deployment (EC2, S3, RDS, IAM) has been terminated. The project is run locally, and the live demo is a reduced version.

---

## Roadmap

- [ ] GitHub Actions CI (lint + tests) with a status badge
- [ ] Kill tests for Kafka and PostgreSQL, with recovery checks
- [ ] Compare rows with produced-event count in the chaos test (data-loss check)
- [ ] Fix partition skew (key choice or more partitions) and show before/after lag
- [ ] Grafana dashboard screenshot under load
- [ ] `docs/benchmarks.md` with hardware and exact commands
- [ ] ML evaluation on real historical data with multiple seeds
- [ ] Raise core-module coverage

---

## Lessons Learned

1. **Package naming conflict:** a local `kafka` package clashed with `kafka-python`; renaming it to `kafka_service` fixed the import.
2. **Serialization:** Pydantic `datetime` values must be converted to JSON-safe values (`model_dump(mode="json")`) before sending to Kafka.
3. **Transaction recovery:** a failed SQL statement aborts the PostgreSQL transaction; `rollback()` is required before the next operation.
4. **Consumer offsets:** `group_id` and `auto_offset_reset` decide what a consumer re-reads, which matters for replay and benchmarks.
5. **PySpark on Windows:** needs correct Java and Hadoop/Windows configuration.
6. **Container import paths:** code that works locally can fail in a container when the Python module path differs.
7. **Missing `curl`:** slim base images do not include it, so a `curl` healthcheck reports `unhealthy`.
8. **Measure honestly:** the rate-limited API test showed that a headline RPS number can include rejected requests.

---

## Live Demo

The deployed demo runs in **demo mode** on Render: Streamlit UI + FastAPI + hosted PostgreSQL with pre-loaded data.

- UI: `<LIVE_UI_URL>`
- API docs: `<LIVE_API_URL>/docs`

The full Kafka + Spark streaming pipeline is **not** running in the live demo. It runs locally with Docker Compose (see the demo video). On the free tier the first request after idle can take about a minute to wake the service.

---

## Author

**Arish Mahammad**

- LinkedIn: https://www.linkedin.com/in/arishmahammad/
- GitHub: https://github.com/rIS-spec
- Email: arishmahammad8@gmail.com

Repository: https://github.com/rIS-spec/real-time-crypto-data-platform