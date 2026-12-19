"""Reproducible Kafka -> PostgreSQL consumer benchmark with p50/p95/p99 latency.

Fixes the previous hardcoded START_OFFSET=30 bug by defaulting to offset 0
and exposing --start-offset and --total-messages CLI flags.
"""

import argparse
from datetime import datetime, timezone
import json
import logging
import statistics
import time

from kafka import KafkaConsumer, TopicPartition
import psycopg2

from api_service.config import get_settings
from api_service.schemas import generate_event_id

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Benchmark Kafka consumer PostgreSQL writes")
    parser.add_argument("--total-messages", type=int, default=1000, help="Number of messages to process")
    parser.add_argument("--start-offset", type=int, default=0, help="Starting Kafka partition offset (default: 0)")
    parser.add_argument("--partition", type=int, default=0, help="Kafka partition number (default: 0)")
    return parser.parse_args(argv)


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    sorted_vals = sorted(values)
    idx = min(int(len(sorted_vals) * pct / 100.0), len(sorted_vals) - 1)
    return sorted_vals[idx]


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    settings = get_settings()

    consumer = KafkaConsumer(
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        enable_auto_commit=False,
    )
    tp = TopicPartition(settings.KAFKA_TOPIC_CRYPTO, args.partition)
    consumer.assign([tp])
    consumer.seek(tp, args.start_offset)

    conn = psycopg2.connect(settings.POSTGRES_URL)
    cursor = conn.cursor()

    logger.info("Waiting for %d messages starting at offset %d", args.total_messages, args.start_offset)

    count = 0
    failures = 0
    latencies_ms: list[float] = []
    start_total = None

    try:
        for message in consumer:
            if count == 0:
                start_total = time.perf_counter()

            data = message.value
            fetched_at = data.get("fetched_at") or datetime.now(timezone.utc).isoformat()
            event_id = data.get("event_id") or generate_event_id(data["coin_id"], f"{fetched_at}-{message.offset}")

            t0 = time.perf_counter()
            try:
                cursor.execute(
                    """
                    INSERT INTO crypto_events
                    (event_id, coin_id, coin_name, symbol, price_usd,
                     price_change_24h, market_cap, volume_24h, fetched_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    (
                        event_id,
                        data["coin_id"],
                        data["coin_name"],
                        data["symbol"],
                        data["price_usd"],
                        data.get("price_change_24h"),
                        data.get("market_cap"),
                        data.get("volume_24h"),
                        fetched_at,
                    ),
                )
                conn.commit()
                latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                count += 1
            except Exception as exc:
                conn.rollback()
                failures += 1
                logger.warning("Failed insert at offset=%s: %s", message.offset, exc)

            if count % 100 == 0 and count > 0:
                logger.info("Processed %d/%d (latest offset=%d)", count, args.total_messages, message.offset)

            if count >= args.total_messages:
                elapsed = time.perf_counter() - start_total
                print("\n========== CONSUMER LOAD TEST ==========")
                print(f"Kafka offsets : {args.start_offset} - {message.offset}")
                print(f"Messages      : {count}")
                print(f"Time          : {elapsed:.3f} sec")
                print(f"Throughput    : {count / elapsed:.2f} events/sec")
                print(f"Latency p50   : {statistics.median(latencies_ms):.2f} ms")
                print(f"Latency p95   : {percentile(latencies_ms, 95):.2f} ms")
                print(f"Latency p99   : {percentile(latencies_ms, 99):.2f} ms")
                print(f"Failures      : {failures}")
                print("=========================================")
                break
    finally:
        cursor.close()
        conn.close()
        consumer.close()


if __name__ == "__main__":
    main()
