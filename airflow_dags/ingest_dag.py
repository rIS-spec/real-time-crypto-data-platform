"""Airflow DAG for scheduled crypto ingestion using Airflow Connections (no hardcoded credentials)."""

from datetime import datetime, timedelta
import logging
import sys

from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sensors.sql import SqlSensor

sys.path.insert(0, "/opt/airflow")

logger = logging.getLogger(__name__)
crypto_dataset = Dataset("postgres://data_platform/crypto_events")


def alert_on_failure(context):
    task_id = context["task_instance"].task_id
    dag_id = context["task_instance"].dag_id
    execution_date = context["execution_date"]
    logger.error("TASK FAILED — DAG: %s | Task: %s | Time: %s", dag_id, task_id, execution_date)


def save_prices_to_db(**context):
    from api_service.fetchers.crypto import fetch_crypto

    hook = PostgresHook(postgres_conn_id="crypto_postgres")
    conn = hook.get_conn()
    cursor = conn.cursor()
    prices = fetch_crypto()
    inserted = 0

    try:
        for price in prices:
            cursor.execute(
                """
                INSERT INTO crypto_events
                (event_id, coin_id, coin_name, symbol, price_usd,
                 price_change_24h, price_change_pct_24h, market_cap,
                 volume_24h, high_24h, low_24h, fetched_at, source)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                """,
                (
                    price.event_id,
                    price.coin_id,
                    price.coin_name,
                    price.symbol,
                    price.price_usd,
                    price.price_change_24h,
                    price.price_change_pct_24h,
                    price.market_cap,
                    price.volume_24h,
                    price.high_24h,
                    price.low_24h,
                    price.fetched_at,
                    price.source,
                ),
            )
            inserted += cursor.rowcount
        conn.commit()
        logger.info("Inserted %d new rows out of %d fetched coins", inserted, len(prices))
        return inserted
    finally:
        cursor.close()
        conn.close()


def log_pipeline_status(**context):
    rows = context["ti"].xcom_pull(task_ids="save_prices_to_db") or 0
    hook = PostgresHook(postgres_conn_id="crypto_postgres")
    conn = hook.get_conn()
    cursor = conn.cursor()
    try:
        cursor.execute(
            """
            INSERT INTO pipeline_logs (pipeline_name, task_name, status, rows_processed)
            VALUES ('crypto_ingest_dag', 'save_prices_to_db', 'success', %s)
            """,
            (rows,),
        )
        conn.commit()
        logger.info("Pipeline log saved via PostgresHook (%d rows)", rows)
    finally:
        cursor.close()
        conn.close()


with DAG(
    dag_id="crypto_ingest_dag",
    start_date=datetime(2026, 5, 14),
    schedule_interval="0 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "on_failure_callback": alert_on_failure,
        "sla": timedelta(minutes=10),
    },
    tags=["crypto", "ingest"],
) as dag:
    check_api = HttpSensor(
        task_id="check_coingecko_api",
        http_conn_id="coingecko_api",
        endpoint="coins/markets",
        request_params={"vs_currency": "usd", "ids": "bitcoin"},
        poke_interval=30,
        timeout=300,
    )

    save_task = PythonOperator(
        task_id="save_prices_to_db",
        python_callable=save_prices_to_db,
        outlets=[crypto_dataset],
    )

    check_db = SqlSensor(
        task_id="check_db_connection",
        conn_id="crypto_postgres",
        sql="SELECT 1 FROM crypto_events LIMIT 1;",
        poke_interval=30,
        timeout=300,
    )

    log_task = PythonOperator(
        task_id="log_pipeline_status",
        python_callable=log_pipeline_status,
    )

    check_api >> save_task >> check_db >> log_task
