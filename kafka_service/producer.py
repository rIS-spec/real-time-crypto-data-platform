"""Kafka producer that fetches live crypto prices and publishes keyed JSON events."""

from datetime import datetime, timezone
import json
import logging
import time

from kafka import KafkaProducer
from kafka.errors import KafkaError
import psycopg2

from api_service.config import get_settings
from api_service.fetchers.crypto import fetch_crypto

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)


def create_producer() -> KafkaProducer:
    settings = get_settings()
    return KafkaProducer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        key_serializer=lambda x: x.encode("utf-8") if x else None,
        retries=3,
        acks="all",
        linger_ms=5,
    )


def log_pipeline_run(
    status: str,
    rows_processed: int = 0,
    rows_failed: int = 0,
    error_message: str | None = None,
    duration_seconds: float = 0.0,
) -> None:
    settings = get_settings()
    conn = None
    cursor = None
    try:
        conn = psycopg2.connect(settings.POSTGRES_URL)
        cursor = conn.cursor()
        now = datetime.now(timezone.utc)
        cursor.execute(
            """
            INSERT INTO pipeline_logs
            (pipeline_name, task_name, status, started_at, finished_at,
             duration_seconds, rows_processed, rows_failed, error_message)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                "crypto_producer",
                "fetch_and_send",
                status,
                now,
                now,
                round(duration_seconds, 2),
                rows_processed,
                rows_failed,
                error_message,
            ),
        )
        conn.commit()
    except Exception as exc:
        logger.error("Failed to log producer pipeline run: %s", exc)
    finally:
        if cursor is not None:
            cursor.close()
        if conn is not None:
            conn.close()


def send_crypto_to_kafka() -> int:
    settings = get_settings()
    start_time = datetime.now(timezone.utc)
    rows_sent = 0
    rows_failed = 0
    producer = None

    try:
        producer = create_producer()
        prices = fetch_crypto()
        logger.info("Fetched %d coins from CoinGecko", len(prices))

        for price in prices:
            payload = price.model_dump(mode="json")
            sent = False
            for attempt in range(1, 4):
                try:
                    future = producer.send(
                        topic=settings.KAFKA_TOPIC_CRYPTO,
                        key=price.coin_id,
                        value=payload,
                    )
                    future.get(timeout=10)
                    logger.info("Sent %s (event_id=%s)", price.coin_id, price.event_id)
                    rows_sent += 1
                    sent = True
                    break
                except KafkaError as exc:
                    logger.warning("Retry %d/3 failed for %s: %s", attempt, price.coin_id, exc)
                    time.sleep(2 ** (attempt - 1))

            if not sent:
                rows_failed += 1
                logger.error("Failed to publish %s after 3 attempts", price.coin_id)

        producer.flush()
        duration = (datetime.now(timezone.utc) - start_time).total_seconds()
        status = "success" if rows_failed == 0 else ("partial" if rows_sent > 0 else "failed")
        log_pipeline_run(status, rows_processed=rows_sent, rows_failed=rows_failed, duration_seconds=duration)
        return rows_sent

    except Exception as exc:
        duration = (datetime.now(timezone.utc) - start_time).total_seconds()
        logger.error("Producer failed: %s", exc)
        log_pipeline_run(
            "failed",
            rows_processed=rows_sent,
            rows_failed=rows_failed,
            error_message=str(exc),
            duration_seconds=duration,
        )
        raise

    finally:
        if producer is not None:
            producer.close()


if __name__ == "__main__":
    send_crypto_to_kafka()
