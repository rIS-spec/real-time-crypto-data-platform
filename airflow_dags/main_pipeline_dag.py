"""TaskFlow API Airflow DAG using Airflow PostgresHook (no hardcoded credentials)."""

from datetime import datetime
import logging
import sys

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

sys.path.insert(0, "/opt/airflow")

logger = logging.getLogger(__name__)


@dag(
    dag_id="main_pipeline_dag",
    start_date=datetime(2026, 5, 15),
    schedule_interval="@hourly",
    catchup=False,
    tags=["crypto", "pipeline"],
)
def main_pipeline():
    @task
    def fetch_prices() -> int:
        from api_service.fetchers.crypto import fetch_crypto

        prices = fetch_crypto()
        logger.info("Fetched %d coins", len(prices))
        return len(prices)

    @task
    def log_status(row_count: int) -> None:
        hook = PostgresHook(postgres_conn_id="crypto_postgres")
        conn = hook.get_conn()
        cursor = conn.cursor()
        try:
            cursor.execute(
                """
                INSERT INTO pipeline_logs (pipeline_name, task_name, status, rows_processed)
                VALUES ('main_pipeline', 'fetch_prices', 'success', %s)
                """,
                (row_count,),
            )
            conn.commit()
            logger.info("Pipeline log saved — %d rows processed", row_count)
        finally:
            cursor.close()
            conn.close()

    count = fetch_prices()
    log_status(count)


main_pipeline()
