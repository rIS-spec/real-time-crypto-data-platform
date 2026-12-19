"""High-throughput Kafka replay benchmark & end-to-end latency profiler.

Usage:
    # Offline dry-run (validates payload generation & latency math without Kafka)
    python -m scripts.load_test_kafka --events 10000 --dry-run

    # Live Kafka replay against local broker
    KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m scripts.load_test_kafka --events 100000

    # Include PostgreSQL E2E latency (processed_at - fetched_at) percentiles
    python -m scripts.load_test_kafka --events 10000 --measure-e2e
"""

from __future__ import annotations

import argparse
import json
import math
import os
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List

COINS = [
    ("bitcoin", "Bitcoin", "BTC", 65000.0),
    ("ethereum", "Ethereum", "ETH", 3200.0),
    ("solana", "Solana", "SOL", 145.0),
    ("dogecoin", "Dogecoin", "DOGE", 0.14),
    ("ripple", "Ripple", "XRP", 0.62),
]


def percentile(values: List[float], p: float) -> float:
    """Compute linear-interpolated percentile p in [0, 100] from a list of floats."""
    if not values:
        return 0.0
    ordered = sorted(values)
    k = (len(ordered) - 1) * (p / 100.0)
    f = math.floor(k)
    c = math.ceil(k)
    if f == c:
        return round(ordered[int(k)], 3)
    return round(ordered[f] + (ordered[c] - ordered[f]) * (k - f), 3)


def make_synthetic_event(run_tag: str, seq: int) -> Dict:
    coin_id, coin_name, symbol, base_price = COINS[seq % len(COINS)]
    jitter = 1.0 + random.uniform(-0.015, 0.015)
    now_iso = datetime.now(timezone.utc).isoformat()
    return {
        "event_id": uuid.uuid5(uuid.NAMESPACE_OID, f"{run_tag}:{seq}").hex,
        "coin_id": coin_id,
        "coin_name": coin_name,
        "symbol": symbol,
        "price_usd": round(base_price * jitter, 6),
        "price_change_24h": round(base_price * (jitter - 1.0), 6),
        "price_change_pct_24h": round((jitter - 1.0) * 100.0, 4),
        "market_cap": round(base_price * 19_000_000 * jitter, 2),
        "volume_24h": round(base_price * 350_000 * jitter, 2),
        "high_24h": round(base_price * 1.02, 6),
        "low_24h": round(base_price * 0.98, 6),
        "fetched_at": now_iso,
        "source": f"load_test:{run_tag}",
    }


def measure_postgres_e2e_latency(run_tag: str) -> Dict:
    from api_service.db import get_db_connection

    with get_db_connection() as conn:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT EXTRACT(EPOCH FROM (processed_at - fetched_at)) * 1000.0 AS latency_ms
            FROM crypto_events
            WHERE source = %s AND processed_at IS NOT NULL
            """,
            (f"load_test:{run_tag}",),
        )
        latencies = [float(r[0]) for r in cur.fetchall() if r[0] is not None and r[0] >= 0]

    return {
        "rows_with_processed_at": len(latencies),
        "p50_ms": percentile(latencies, 50),
        "p95_ms": percentile(latencies, 95),
        "p99_ms": percentile(latencies, 99),
        "max_ms": round(max(latencies), 3) if latencies else 0.0,
    }


def run_benchmark(events: int, topic: str, bootstrap: str, dry_run: bool, measure_e2e: bool, wait_seconds: int) -> Dict:
    run_tag = uuid.uuid4().hex[:8]
    start = time.perf_counter()
    sent = 0
    failed = 0

    if dry_run:
        for i in range(events):
            _ = json.dumps(make_synthetic_event(run_tag, i))
            sent += 1
    else:
        from kafka import KafkaProducer

        producer = KafkaProducer(
            bootstrap_servers=bootstrap.split(","),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8"),
            acks="all",
            linger_ms=20,
            batch_size=65536,
        )
        for i in range(events):
            ev = make_synthetic_event(run_tag, i)
            try:
                producer.send(topic, key=ev["coin_id"], value=ev)
                sent += 1
            except Exception:
                failed += 1
        producer.flush()
        producer.close()

    elapsed = max(time.perf_counter() - start, 1e-6)
    report: Dict = {
        "run_tag": run_tag,
        "mode": "dry_run" if dry_run else "live_kafka",
        "topic": topic,
        "events_requested": events,
        "events_sent": sent,
        "events_failed": failed,
        "elapsed_seconds": round(elapsed, 3),
        "throughput_events_per_sec": round(sent / elapsed, 2),
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }

    if measure_e2e and not dry_run:
        if wait_seconds > 0:
            time.sleep(wait_seconds)
        report["e2e_latency"] = measure_postgres_e2e_latency(run_tag)

    out_path = Path("benchmarks/kafka_load_report.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description="Kafka replay throughput & E2E latency benchmark")
    parser.add_argument("--events", type=int, default=10000, help="Number of synthetic events to produce")
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_CRYPTO", "crypto-events"))
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--dry-run", action="store_true", help="Serialize locally without connecting to Kafka")
    parser.add_argument("--measure-e2e", action="store_true", help="Query Postgres for processed_at - fetched_at p50/p95/p99")
    parser.add_argument("--wait-seconds", type=int, default=15, help="Wait before querying Postgres E2E latency")
    args = parser.parse_args()

    report = run_benchmark(
        events=args.events,
        topic=args.topic,
        bootstrap=args.bootstrap,
        dry_run=args.dry_run,
        measure_e2e=args.measure_e2e,
        wait_seconds=args.wait_seconds,
    )
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
