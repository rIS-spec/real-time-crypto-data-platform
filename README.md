# Real-Time Crypto Data Platform

[Dashboard](https://real-time-crypto-platform.streamlit.app/) · [API explorer](https://real-time-crypto-data-platform.onrender.com/docs) · [Deployment code](https://github.com/rIS-spec/real-time-crypto-platform-deployment) · [CI runs](https://github.com/rIS-spec/real-time-crypto-data-platform/actions)

This project tracks Bitcoin, Ethereum, Solana, XRP and Dogecoin. It uses Kafka and Spark to process price events and Airflow to schedule hourly collection and downstream analytics. Both paths write to PostgreSQL.

**Try the public demo.** Select a market, switch between 7, 14 and 30 days, and open **Compare markets** to see percentage changes from each market’s first observation. The hosted Streamlit dashboard and Render API serve a read-only snapshot through 18 December 2026 UTC. Live collection runs locally in Docker Compose.

## What happens when Spark stops?

In a local recovery test, the producer sent five events while Spark was offline. Kafka’s end offset advanced from 5 to 10. After container replacement, Spark resumed at batch 3 from offset 5 using the original query ID. All five event IDs matched the new PostgreSQL rows. The duplicate check returned zero repeated non-null IDs.

[Consumer](spark_processing/consumer.py) · [Transactional sink](spark_processing/event_sink.py) · [Checkpoint migration](scripts/migrate_spark_checkpoint.py) · [Migration tests](tests/test_spark_migration.py)

## Architecture

```mermaid
flowchart TD
    CG[CoinGecko] --> PUB[Python producer]
    PUB --> K[Kafka crypto-events]
    K --> S[Spark Structured Streaming]
    S <--> V[(Checkpoint volume)]
    S -->|Batch insert| DB[(PostgreSQL)]
    CG --> A[Airflow hourly ingestion]
    A -->|Insert prices| DB
    A -->|Dataset update after save| B[Airflow analytics]
    DB -->|Read prices| B
    DB --> API[FastAPI]
    API <--> R[(Redis)]
    P[Prometheus] -->|Scrape metrics| API
```

- **Streaming.** Each [producer invocation](kafka_service/producer.py) fetches a set of prices and waits for Kafka acknowledgements. The Spark consumer stays running. It reads up to 5,000 offsets per trigger and sends rows through the driver to PostgreSQL using psycopg2.
- **Scheduling.** [Ingestion](airflow_dags/ingest_dag.py) writes directly to PostgreSQL. A successful save publishes a dataset event, so [analytics](airflow_dags/analytics_dag.py) can begin while ingestion finishes validation and logging. The separate [TaskFlow DAG](airflow_dags/main_pipeline_dag.py) fetches prices and logs a count.
- **Storage and analysis.** See the [warehouse schema](warehouse/create_tables.sql), [medallion transformations](warehouse/medallion.py), [dbt models](dbt_project/models/) and [ML evaluation](ml_models/evaluate.py). The analytics DAG calculates per-coin aggregates over the stored rows, which can include test data.

## Run locally

Use a fresh clone, Docker Desktop with Compose v2, Git and Python 3.11 or 3.12. Commands below use Windows Command Prompt.

> **Existing installations:** If the only checkpoint is inside an older Spark container, follow [Checkpoint migration](#checkpoint-migration) before recreating it. Keep existing database credentials and the original Airflow Fernet key.

```bat
git clone https://github.com/rIS-spec/real-time-crypto-data-platform.git
cd real-time-crypto-data-platform
copy .env.example .env
```

Edit the local `.env` before starting the stack. Keep credentials private.

| Variables | Local configuration |
|---|---|
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Choose a local database user and password. Keep the default database name `data_platform`. |
| `AIRFLOW_DATABASE_URL`, `CRYPTO_POSTGRES_URL` | Replace the sample credentials in both URLs. Preserve their respective schemes and the Docker host `postgres:5432`. URL-encode special characters in credentials. |
| `AIRFLOW_ADMIN_USER`, `AIRFLOW_ADMIN_PASSWORD` | Set the web login and a separate password. |
| `AIRFLOW_FERNET_KEY` | Generate once for a new installation using the command below. Save the complete output privately. |
| `JWT_SECRET_KEY` | Set an independent random secret. Clear unused SMTP placeholders. |

```bat
docker run --rm --entrypoint python apache/airflow:2.8.0-python3.11 -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

After saving the configuration, start the services. The one-time `kafka-init` service creates missing event and dead-letter topics with one partition and one replica by default. Spark waits for initialization to succeed.

```bat
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs --tail=20 kafka-init
```

Once Kafka, PostgreSQL and FastAPI are ready, publish a batch. Compare the event IDs in the producer output with the latest processed rows. Replace `YOUR_DB_USER` below with your local PostgreSQL user.

```bat
docker compose exec fastapi python -m kafka_service.producer
docker exec kafka_broker kafka-get-offsets --bootstrap-server kafka:29092 --topic crypto-events
docker compose logs --tail=60 spark
docker exec postgres_db psql -U YOUR_DB_USER -d data_platform -c "SELECT event_id,coin_id,processed_at FROM crypto_events WHERE processed_at IS NOT NULL ORDER BY processed_at DESC LIMIT 5;"
```

### Airflow

Check [Airflow](http://localhost:8080/health) for a healthy scheduler and metadatabase. Enable analytics first so it can receive the next dataset event. Enabling ingestion starts hourly API calls and database writes.

```bat
docker compose exec airflow airflow dags list-import-errors
docker compose exec airflow airflow dags unpause analytics_dag
docker compose exec airflow airflow dags unpause crypto_ingest_dag
docker compose exec airflow airflow dags list-runs -d analytics_dag
```

Look for a successful `dataset_triggered` run after ingestion. In the local verification, a scheduled ingestion completed in 6.49 seconds and its associated analytics run took 1.11 seconds.

### Local links

| What | URL |
|---|---|
| API docs | http://localhost:8000/docs |
| Markets endpoint | http://localhost:8000/api/v1/markets |
| Metrics | http://localhost:8000/metrics |
| Dashboard | http://localhost:8501 |
| Kafka UI | http://localhost:8090 |
| Airflow | http://localhost:8080 |
| Prometheus | http://localhost:9090 |

## Recovery and limits

Spark can retry a batch after the database transaction commits. The sink uses a unique event ID and `ON CONFLICT (event_id) DO NOTHING` to handle repeat deliveries. A fresh observation at a different fetch time can have a new ID. This design provides at-least-once processing with idempotent inserts.

- The checkpoint volume preserves offsets across Spark container replacement. Recovery also requires Kafka to retain the relevant records. A single broker offers no replica failover.
- Spark filters missing coin IDs and nonpositive prices. Rows reaching the sink without a usable event ID fail the batch. Creating a dead-letter topic alone does not route these records to it.
- The current driver-side writer targets a single-machine workload. Measure database throughput before increasing the batch size.

### Checkpoint migration

Only for existing installations moving from container-local checkpoints to the named volume. With the original container still present, build the replacement and test the sink using a temporary PostgreSQL table.

```bat
docker compose build spark
docker compose run --rm --no-deps kafka-init
docker compose run --rm --no-deps -T --entrypoint python3 spark spark_processing/event_sink.py
python scripts\migrate_spark_checkpoint.py
```

Stop on any error. The script stops Spark, backs up the checkpoint outside the repository and verifies the copied files. Only after verification, replace the consumer and compare its query ID and resumed offset with the backup and previous logs.

```bat
docker compose up -d --no-deps --force-recreate spark
docker exec spark_consumer cat /tmp/spark_checkpoints/crypto/metadata
docker compose logs --tail=100 spark
```

Keep the backup until recovery is confirmed. Avoid deleting volumes.

## Tests and measurements

The local Python 3.12.4 run passed **39 tests** with three warnings. Ruff passed. [CI configuration](.github/workflows/ci.yml) targets Python 3.11 and 3.12. The container recovery test above was performed separately.

```bat
python -m venv .venv
.venv\Scripts\activate.bat
python -m pip install -r requirements.txt
python -m pytest tests -q
python -m ruff check .
```

### Earlier benchmark runs

These reports were recorded on 18 December 2026, before the Spark sink upgrade. They provide baselines for a future rerun.

| Experiment | Recorded result | Scope |
|---|---|---|
| [Kafka producer](benchmarks/kafka_load_report.json) | 10,000 sends in 4.542 s, zero failed sends | 2,201.89 producer events/s. The latency sample covers 423 rows with processing timestamps. |
| [API burst](benchmarks/api_load_report.json) | 120 successes and 80 errors across 200 requests | 10 concurrent clients. The reported 150.49 requests/s includes errors. |
| [Spark restarts](benchmarks/chaos_kill_report.json) | Five checks passed with 10,381 unique IDs | Counts stayed unchanged across restarts. The later five-event test separately verified backlog recovery. |

### Anomaly detection

[Evaluation report](ml_models/evaluation_report.json) · [Testing notes](README_TESTING.md)

Run with `python -m ml_models.evaluate` on a **synthetic random walk** (219 train, 91 test samples, 6 injected spikes).

| Model | Precision | Recall | F1 | TP / FP / FN | Latency (ms) |
|---|---:|---:|---:|:---:|---:|
| Rolling z-score baseline | 0.5455 | 1.0000 | **0.7059** | 6 / 5 / 0 | 0.355 |
| Local Outlier Factor | 0.2857 | 1.0000 | 0.4444 | 6 / 15 / 0 | 5.599 |
| Isolation Forest (stationary features) | 0.1463 | 1.0000 | 0.2553 | 6 / 35 / 0 | 6.163 |
| Isolation Forest (all features incl. raw price) | 0.1071 | 1.0000 | 0.1935 | 6 / 50 / 0 | 13.153 |

The rolling z-score baseline had the highest F1 on these six injected spikes. Real-market precision and recall remain unmeasured.

## Author

[Arish Mahammad](https://github.com/rIS-spec) · [LinkedIn](https://www.linkedin.com/in/arishmahammad/)
