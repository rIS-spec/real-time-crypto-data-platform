"""Reliable Kafka consumer with idempotent PostgreSQL writes, manual offset commits, and DLQ."""

from datetime import datetime, timezone
import json
import logging
import signal
import time
from typing import Any, Optional, Tuple

from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
import psycopg2
from pydantic import ValidationError

from api_service.config import get_settings
from api_service.schemas import CryptoPrice

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

_running = True


def _handle_shutdown(signum, frame) -> None:
    global _running
    logger.info("Received signal %s — shutting down consumer gracefully...", signum)
    _running = False


def create_consumer() -> KafkaConsumer:
    settings = get_settings()
    return KafkaConsumer(
        settings.KAFKA_TOPIC_CRYPTO,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        group_id=settings.KAFKA_CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )


def create_dlq_producer() -> KafkaProducer:
    settings = get_settings()
    return KafkaProducer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        acks="all",
        retries=3,
    )


def create_db_connection():
    settings = get_settings()
    conn = psycopg2.connect(settings.POSTGRES_URL)
    logger.info("Connected to PostgreSQL")
    return conn


def validate_crypto_event(raw_data: Any) -> Tuple[Optional[CryptoPrice], Optional[str]]:
    """Validate an incoming Kafka payload against the CryptoPrice contract."""
    if not isinstance(raw_data, dict):
        return None, "Payload is not a JSON object"
    try:
        event = CryptoPrice.model_validate(raw_data)
        return event, None
    except ValidationError as exc:
        return None, str(exc)


def log_data_quality_failure(
    conn,
    source_topic: str,
    error_reason: str,
    raw_payload: Any,
    kafka_partition: Optional[int] = None,
    kafka_offset: Optional[int] = None,
) -> None:
    """Persist validation or exhausted-write failures to data_quality_logs."""
    coin_id = raw_payload.get("coin_id") if isinstance(raw_payload, dict) else None
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO data_quality_logs
                (source_topic, coin_id, error_reason, raw_payload, kafka_partition, kafka_offset)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (
                    source_topic,
                    str(coin_id)[:50] if coin_id is not None else None,
                    error_reason[:1000],
                    json.dumps(raw_payload, default=str)[:4000],
                    kafka_partition,
                    kafka_offset,
                ),
            )
        conn.commit()
    except Exception as exc:
        logger.warning("Could not write to data_quality_logs: %s", exc)
        try:
            conn.rollback()
        except Exception:
            pass


def publish_to_dlq(
    dlq_producer: Optional[KafkaProducer],
    raw_payload: Any,
    error_reason: str,
    source_topic: str,
    partition: Optional[int] = None,
    offset: Optional[int] = None,
) -> None:
    """Send invalid or unprocessable messages to the Dead Letter Queue topic."""
    if dlq_producer is None:
        return
    settings = get_settings()
    dlq_envelope = {
        "source_topic": source_topic,
        "partition": partition,
        "offset": offset,
        "error_reason": error_reason,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "payload": raw_payload,
    }
    try:
        dlq_producer.send(settings.KAFKA_TOPIC_DLQ, value=dlq_envelope)
        dlq_producer.flush(timeout=5)
        logger.warning("Routed message (partition=%s, offset=%s) to DLQ", partition, offset)
    except Exception as exc:
        logger.error("Failed to publish to DLQ: %s", exc)


def upsert_crypto_event(cursor, event: CryptoPrice) -> bool:
    """Idempotently insert a validated CryptoPrice event.

    Returns True if a new row was inserted, False if it was a duplicate.
    """
    cursor.execute(
        """
        INSERT INTO crypto_events
        (event_id, coin_id, coin_name, symbol, price_usd,
         price_change_24h, price_change_pct_24h, market_cap, volume_24h,
         high_24h, low_24h, fetched_at, processed_at, source)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
        """,
        (
            event.event_id,
            event.coin_id,
            event.coin_name,
            event.symbol,
            event.price_usd,
            event.price_change_24h,
            event.price_change_pct_24h,
            event.market_cap,
            event.volume_24h,
            event.high_24h,
            event.low_24h,
            event.fetched_at,
            datetime.now(timezone.utc),
            event.source,
        ),
    )
    return cursor.rowcount > 0


def process_message(
    message: Any,
    consumer: Any,
    conn: Any,
    cursor: Any,
    dlq_producer: Optional[KafkaProducer] = None,
    max_retries: int = 3,
    retry_delay: float = 2.0,
) -> str:
    """Process one Kafka message with validation, retries, DLQ, and manual commit.

    Returns one of: 'inserted', 'duplicate', 'dlq', 'failed'.
    """
    raw_data = message.value
    topic = getattr(message, "topic", "crypto-events")
    partition = getattr(message, "partition", None)
    offset = getattr(message, "offset", None)

    event, validation_error = validate_crypto_event(raw_data)
    if validation_error is not None or event is None:
        logger.warning("Validation failed for offset=%s: %s", offset, validation_error)
        publish_to_dlq(dlq_producer, raw_data, validation_error or "invalid", topic, partition, offset)
        log_data_quality_failure(conn, topic, validation_error or "invalid", raw_data, partition, offset)
        consumer.commit()
        return "dlq"

    for attempt in range(1, max_retries + 1):
        try:
            inserted = upsert_crypto_event(cursor, event)
            conn.commit()
            consumer.commit()
            if inserted:
                logger.info("Saved %s (event_id=%s, offset=%s)", event.coin_id, event.event_id, offset)
                return "inserted"
            logger.info("Skipped duplicate %s (event_id=%s, offset=%s)", event.coin_id, event.event_id, offset)
            return "duplicate"
        except Exception as exc:
            logger.warning(
                "DB retry %d/%d failed for %s (offset=%s): %s",
                attempt,
                max_retries,
                event.coin_id,
                offset,
                exc,
            )
            try:
                conn.rollback()
            except Exception:
                pass
            if attempt < max_retries and retry_delay > 0:
                time.sleep(retry_delay * attempt)

    # All DB retries failed: do NOT commit offset so Kafka replays this message after recovery.
    logger.error(
        "Failed to save %s (offset=%s) after %d attempts — offset NOT committed",
        event.coin_id,
        offset,
        max_retries,
    )
    return "failed"


def determine_run_status(rows_saved: int, rows_failed: int, fatal_error: Optional[Exception] = None) -> str:
    if fatal_error is not None:
        return "failed"
    if rows_failed > 0 and rows_saved == 0:
        return "failed"
    if rows_failed > 0:
        return "partial"
    return "success"


def log_pipeline_run(
    status: str,
    rows_processed: int = 0,
    rows_failed: int = 0,
    error_message: Optional[str] = None,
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
                "crypto_consumer",
                "consume_and_save",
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
        logger.error("Failed to log pipeline run: %s", exc)
    finally:
        if cursor is not None:
            cursor.close()
        if conn is not None:
            conn.close()


def consume_crypto_from_kafka() -> None:
    global _running
    _running = True
    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    start_time = datetime.now(timezone.utc)
    rows_saved = 0
    rows_failed = 0
    fatal_error: Optional[Exception] = None

    consumer = None
    dlq_producer = None
    conn = None
    cursor = None

    try:
        consumer = create_consumer()
        dlq_producer = create_dlq_producer()
        conn = create_db_connection()
        cursor = conn.cursor()

        logger.info("Consumer started — listening for messages with manual offset commits")
        while _running:
            batches = consumer.poll(timeout_ms=1000)
            for _tp, messages in batches.items():
                for message in messages:
                    outcome = process_message(
                        message=message,
                        consumer=consumer,
                        conn=conn,
                        cursor=cursor,
                        dlq_producer=dlq_producer,
                    )
                    if outcome == "inserted":
                        rows_saved += 1
                    elif outcome == "failed":
                        rows_failed += 1

    except KafkaError as exc:
        fatal_error = exc
        logger.error("Kafka error: %s", exc)
        raise
    except Exception as exc:
        fatal_error = exc
        logger.error("Consumer failed: %s", exc)
        raise
    finally:
        duration = (datetime.now(timezone.utc) - start_time).total_seconds()
        status = determine_run_status(rows_saved, rows_failed, fatal_error)
        error_msg = str(fatal_error) if fatal_error else (
            f"{rows_failed} message(s) failed DB write" if rows_failed > 0 else None
        )
        log_pipeline_run(
            status=status,
            rows_processed=rows_saved,
            rows_failed=rows_failed,
            error_message=error_msg,
            duration_seconds=duration,
        )
        if cursor is not None:
            cursor.close()
        if conn is not None:
            conn.close()
        if dlq_producer is not None:
            dlq_producer.close()
        if consumer is not None:
            consumer.close()
        logger.info("Consumer stopped cleanly (status=%s, saved=%d, failed=%d)", status, rows_saved, rows_failed)


if __name__ == "__main__":
    consume_crypto_from_kafka()
