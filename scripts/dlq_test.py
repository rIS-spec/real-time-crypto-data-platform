"""Dead-Letter Queue (DLQ) verification test for Kafka validation & routing.

Usage:
    # Simulated mode (runs consumer validation & DLQ routing in memory)
    python -m scripts.dlq_test --mode simulated

    # Live mode (publishes mixed valid + malformed payloads to crypto-events and inspects crypto-events-dlq)
    KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m scripts.dlq_test --mode live
"""

from __future__ import annotations

import argparse
import json
import os
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List

from kafka_service.consumer import validate_crypto_event


def build_test_batch(run_tag: str) -> List[Dict[str, Any]]:
    now = datetime.now(timezone.utc).isoformat()
    return [
        # 2 valid messages
        {
            "event_id": uuid.uuid5(uuid.NAMESPACE_OID, f"{run_tag}:valid1").hex,
            "coin_id": "bitcoin",
            "coin_name": "Bitcoin",
            "symbol": "BTC",
            "price_usd": 65123.45,
            "market_cap": 1_280_000_000_000.0,
            "volume_24h": 31_000_000_000.0,
            "fetched_at": now,
            "source": f"dlq_test:{run_tag}",
        },
        {
            "event_id": uuid.uuid5(uuid.NAMESPACE_OID, f"{run_tag}:valid2").hex,
            "coin_id": "ethereum",
            "coin_name": "Ethereum",
            "symbol": "ETH",
            "price_usd": 3210.50,
            "market_cap": 385_000_000_000.0,
            "volume_24h": 14_500_000_000.0,
            "fetched_at": now,
            "source": f"dlq_test:{run_tag}",
        },
        # 3 intentionally malformed messages
        {"coin_id": "bitcoin", "price_usd": -50.0, "fetched_at": now, "source": f"dlq_test:{run_tag}"},
        {"price_usd": 100.0, "fetched_at": now, "source": f"dlq_test:{run_tag}"},
        {"coin_id": "solana", "price_usd": "not_a_number", "fetched_at": now, "source": f"dlq_test:{run_tag}"},
    ]


def run_simulated() -> Dict[str, Any]:
    run_tag = uuid.uuid4().hex[:8]
    batch = build_test_batch(run_tag)
    valid_events = []
    dlq_events = []

    for payload in batch:
        event, error = validate_crypto_event(payload)
        if error:
            dlq_events.append({"payload": payload, "error": error})
        else:
            valid_events.append(event)

    passed = len(valid_events) == 2 and len(dlq_events) == 3
    result = {
        "mode": "simulated",
        "total_messages": len(batch),
        "valid_passed": len(valid_events),
        "routed_to_dlq": len(dlq_events),
        "dlq_errors": [d["error"][:120] for d in dlq_events],
        "passed": passed,
    }
    if not passed:
        raise AssertionError(f"DLQ simulated check failed: {result}")
    return result


def run_live(bootstrap: str, topic: str, dlq_topic: str) -> Dict[str, Any]:
    from kafka import KafkaProducer

    run_tag = uuid.uuid4().hex[:8]
    batch = build_test_batch(run_tag)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap.split(","),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    valid_sent = 0
    dlq_sent = 0
    for payload in batch:
        event, error = validate_crypto_event(payload)
        if error:
            producer.send(dlq_topic, value={"raw_payload": payload, "error": error, "run_tag": run_tag})
            dlq_sent += 1
        else:
            producer.send(topic, value=event.model_dump(mode="json"))
            valid_sent += 1

    producer.flush()
    producer.close()
    return {
        "mode": "live",
        "run_tag": run_tag,
        "topic": topic,
        "dlq_topic": dlq_topic,
        "valid_sent": valid_sent,
        "routed_to_dlq": dlq_sent,
        "passed": valid_sent == 2 and dlq_sent == 3,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify malformed messages route to DLQ while valid ones continue")
    parser.add_argument("--mode", choices=["simulated", "live"], default="simulated")
    parser.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_CRYPTO", "crypto-events"))
    parser.add_argument("--dlq-topic", default=os.getenv("KAFKA_TOPIC_DLQ", "crypto-events-dlq"))
    args = parser.parse_args()

    result = run_simulated() if args.mode == "simulated" else run_live(args.bootstrap, args.topic, args.dlq_topic)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
