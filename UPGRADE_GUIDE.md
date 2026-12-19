# Upgrade & Local Testing Guide (Fresher-Ready v2.0)

This guide summarizes what was fixed/upgraded in **Real-Time Crypto Market Intelligence & Anomaly Detection Platform (v2.0)**, how to test everything on your local machine (Windows PowerShell / WSL2), and what to build next to stand out in 2026 fresher interviews.

---

## 1. Security First (Do This Before Pushing to GitHub)

1. Because the original public repo had a hardcoded database password in `airflow_dags/ingest_dag.py`, `airflow_dags/main_pipeline_dag.py`, `airflow_dags/api_service/config.py`, and `spark_processing/consumer.py`, **rotate that password anywhere it is active or reused** (local PostgreSQL, Neon, AWS RDS, etc.).
2. All hardcoded credentials have been removed from the codebase.
3. Copy `.env.example` to `.env` and fill in your private values:
   - **Windows PowerShell:** `Copy-Item .env.example .env`
   - **WSL2 / Linux / macOS:** `cp .env.example .env`
4. Verify `.env` is ignored by Git (`git status` should never show `.env`).

---

## 2. What Was Upgraded in v2.0

| Area | Fix / Feature Added | File(s) |
|---|---|---|
| **Security & Config** | Removed hardcoded DB passwords, made `POSTGRES_SSLMODE` configurable (`disable` for local Docker, `require` for Neon/RDS), converted `requirements.txt` from UTF-16 to UTF-8 | `.env.example`, `api_service/config.py`, `airflow_dags/*.py`, `spark_processing/consumer.py`, `docker-compose.yml` |
| **Repo Hygiene** | Removed `a.out`, `main`, `consumer_log.txt`, `error_log.txt`, duplicate `env.example`, and duplicate `airflow_dags/api_service/` | Repository root, `airflow_dags/` |
| **Kafka Reliability** | Deterministic SHA-256 `event_id` for idempotent writes (`ON CONFLICT DO NOTHING`), manual `consumer.commit()` *only* after successful DB commit, Dead Letter Queue (`crypto-events-dlq` + `data_quality_logs`), accurate `success`/`partial`/`failed` status logging, graceful `SIGINT`/`SIGTERM` shutdown | `api_service/schemas.py`, `kafka_service/producer.py`, `kafka_service/consumer.py` |
| **Spark Integration** | Aligned Spark streaming consumer topic (`crypto-events`) and schema with the Kafka producer contract; removed hardcoded JDBC host & credentials | `spark_processing/consumer.py`, `spark_processing/transformations.py` |
| **Database Schema** | Added `dim_coin`, `event_id UNIQUE`, `data_quality_logs`, `ml_predictions.anomaly_score` + `source_event_id UNIQUE`, and Gold SQL views (`vw_coin_analytics`, `vw_market_summary`) using `LAG()`, `ROW_NUMBER()`, rolling avg/std | `warehouse/create_tables.sql` |
| **FastAPI Backend** | Added `ThreadedConnectionPool`, modern `lifespan` manager, real 503 readiness check on `/crypto/health`, pagination (`limit`, `offset`), and new endpoints: `/crypto/anomalies`, `/crypto/analytics/summary`, `/crypto/pipeline/status` | `api_service/db.py`, `api_service/main.py`, `api_service/routes.py` |
| **ML Pipeline** | Parameterized SQL (fixes SQL injection risk), added `log_return` & `rolling_zscore`, chronological 80/20 training split, renamed score to `anomaly_score`, idempotent predictions (`ON CONFLICT DO NOTHING`), new baseline comparison script (Rolling Z-score vs Isolation Forest) | `ml_models/features.py`, `ml_models/train_model.py`, `ml_models/predict.py`, `ml_models/evaluate.py` |
| **Dashboard** | Fixed `ADA` → `XRP`, fixed bar chart from `.max()` to **latest price**, added data freshness + volatility metrics, added shared `.env` + `st.secrets` DB helper, clarified `anomaly_score` | `dashboard/db.py`, `dashboard/pages/overview.py`, `dashboard/pages/anomalies.py` |
| **Benchmark** | Fixed hardcoded `START_OFFSET=30` bug (now defaults to `0` via `--start-offset`), added p50/p95/p99 per-message write latency | `benchmarks/benchmark_1000_consumer.py` |
| **Testing & CI** | Replaced empty test files with 22 passing unit tests + Ruff linting + GitHub Actions CI workflow | `tests/*.py`, `pyproject.toml`, `.github/workflows/ci.yml` |

---

## 3. How to Test on Your Local Machine

### A. Quick Unit Tests & Lint (No Docker needed — takes ~3 seconds)
```bash
python -m venv .venv
# PowerShell: .venv\Scripts\Activate.ps1
# WSL2/Linux: source .venv/bin/activate

pip install -r requirements.txt
ruff check api_service kafka_service ml_models dashboard benchmarks tests
pytest
python -m ml_models.evaluate
```

### B. Full Docker Stack Test
```bash
cp .env.example .env    # Edit with your own local values first!
docker compose up -d --build
docker compose ps
```
Then open:
- FastAPI Swagger UI: `http://localhost:8000/docs`
- Readiness check: `http://localhost:8000/crypto/health`
- Kafka UI: `http://localhost:8090`
- Airflow UI: `http://localhost:8080`
- Streamlit Dashboard: `http://localhost:8501`

### C. Signature Interview Demo: Database-Crash Recovery Test
This is the single strongest demo you can show a fresher-role interviewer:
1. Start the stack (`docker compose up -d postgres kafka zookeeper`).
2. Start the consumer: `python -m kafka_service.consumer`.
3. Produce 1,000 events: `python -m benchmarks.benchmark_1000_producer`.
4. While the consumer is running, stop PostgreSQL: `docker compose stop postgres`.
5. Notice the consumer retries 3 times, rolls back, **does NOT commit the Kafka offset**, and preserves the unprocessed messages.
6. Restart PostgreSQL: `docker compose start postgres`.
7. Restart the consumer and verify with SQL:
   ```sql
   SELECT COUNT(*) AS total_rows, COUNT(DISTINCT event_id) AS unique_events FROM crypto_events;
   ```
   `total_rows` should equal `unique_events` (zero duplicates!).

---

## 4. What to Add Next (Optional Next-Step Upgrades)

Don't over-engineer with 10-year-experience tools. As a 2026 fresher, add **only 1–2** of these next based on your target role:
- **Backend Engineer:** Add Redis caching on `/crypto/prices`, JWT auth for a user `/watchlist`, or Alembic migrations.
- **Data Engineer:** Add a small `dbt` project (`stg_crypto_events`, `fct_hourly_market`) + Testcontainers integration test in CI.
- **ML / Data Science:** Run `ml_models/evaluate.py` on real collected data (once you have 500+ rows per coin) and log parameters/metrics with MLflow.
- **Observability:** Add Prometheus `/metrics` (`prometheus-fastapi-instrumentator`) and a simple Grafana dashboard.
