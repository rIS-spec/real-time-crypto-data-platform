# Testing, Reliability & Benchmarking Guide (v4.0)

This guide tracks **what has actually been verified** vs. **what still needs to be run locally against your live Docker stack**. Never report unrun or container-only checks as passed in your README or CV.

## 1. Quick Fix Verification (Run First)
After extracting v4.0, rebuild only the two patched services:

```powershell
docker compose up -d --build fastapi spark
docker compose ps
```

Expected: `fastapi` reports **`(healthy)`** (now uses Python `urllib.request` instead of `curl`) and `spark_consumer` has `postgresql:42.7.3` baked into its image.

## 2. Automated Tests, Coverage & CI
Run on your own Python 3.12 machine:

```powershell
pip install -r requirements.txt
ruff check api_service kafka_service ml_models dashboard benchmarks warehouse scripts tests
pytest --cov=api_service --cov=kafka_service --cov=ml_models --cov=warehouse --cov=scripts --cov-report=term-missing
```

GitHub Actions (`.github/workflows/ci.yml`) now runs lint, `pytest --cov`, simulated DLQ, simulated idempotency, and simulated crash recovery on **both Python 3.11 and Python 3.12**.

## 3. High-Priority Live Reliability & Load Benchmarks
Run these against your live local Docker stack and paste the real JSON outputs into your README:

| Benchmark | Command | Output File |
| :--- | :--- | :--- |
| **Kafka Throughput + E2E Latency (p50/p95/p99)** | `python -m scripts.load_test_kafka --events 10000 --measure-e2e --wait-seconds 20` | `benchmarks/kafka_load_report.json` |
| **API Load Test (RPS + p50/p95/p99)** | `python -m scripts.api_load_test --url http://localhost:8000/api/v1/markets --requests 200 --concurrency 10` | `benchmarks/api_load_report.json` |
| **DLQ Live Routing Test** | `python -m scripts.dlq_test --mode live` | stdout JSON |
| **Idempotency Live DB Test** | `python -m scripts.idempotency_test --mode live` | stdout JSON |
| **Real `docker kill` Recovery (5 runs)** | `python -m scripts.chaos_kill_test --runs 5 --container spark_consumer` | `benchmarks/chaos_kill_report.json` |

## 4. Security Check Before Pushing to GitHub
Check both your working tree **and** git history for secrets:

```powershell
git status
git log --all -S "POSTGRES_PASSWORD" --oneline
```

Confirm `.env` is listed in `.gitignore` and never committed. If any real credential was ever pushed to git history, rotate it immediately and clean history before making the repo public.
