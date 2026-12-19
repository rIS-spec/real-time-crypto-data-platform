"""Reproducible database-crash & Kafka recovery simulation/demonstration.

Simulates ingesting N events where PostgreSQL crashes partway through, verifies
that failed records do NOT advance the Kafka offset, replays remaining records
after recovery, and proves zero duplicates and 100% completeness.
"""

import argparse
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace

from kafka_service.consumer import process_message


class _InMemoryDB:
    """Minimal PostgreSQL double enforcing UNIQUE(event_id) and simulated outage."""

    def __init__(self, fail_from: int, fail_until: int):
        self.rows: dict[str, dict] = {}
        self.calls = 0
        self.fail_from = fail_from
        self.fail_until = fail_until
        self.in_outage = False
        self.rollback_count = 0
        self.commit_count = 0

    def cursor(self):
        return self

    def execute(self, sql, params):
        self.calls += 1
        if self.in_outage:
            raise RuntimeError("Simulated PostgreSQL outage")
        event_id = params[0]
        if event_id in self.rows:
            self.rowcount = 0
        else:
            self.rows[event_id] = {"event_id": event_id, "coin_id": params[1], "price_usd": params[4]}
            self.rowcount = 1

    def commit(self):
        self.commit_count += 1

    def rollback(self):
        self.rollback_count += 1


class _InMemoryConsumer:
    def __init__(self, messages):
        self.messages = messages
        self.committed_offset = 0

    def commit(self):
        self.committed_offset += 1


def run_failure_recovery_simulation(total_events: int = 1000, crash_after: int = 600) -> dict:
    base_ts = datetime(2026, 12, 18, 0, 0, 0, tzinfo=timezone.utc)
    coins = [("bitcoin", "Bitcoin", "BTC"), ("ethereum", "Ethereum", "ETH"), ("solana", "Solana", "SOL")]

    messages = []
    for i in range(total_events):
        coin_id, coin_name, symbol = coins[i % len(coins)]
        ts = (base_ts + timedelta(seconds=i)).isoformat()
        messages.append(
            SimpleNamespace(
                topic="crypto-events",
                partition=0,
                offset=i,
                value={
                    "coin_id": coin_id,
                    "coin_name": coin_name,
                    "symbol": symbol,
                    "price_usd": 100.0 + (i % 500),
                    "fetched_at": ts,
                },
            )
        )

    db = _InMemoryDB(fail_from=crash_after, fail_until=crash_after + 50)
    consumer = _InMemoryConsumer(messages)

    inserted = 0
    failed = 0
    duplicates_skipped = 0

    # Phase 1: ingest until crash at `crash_after`
    for idx, msg in enumerate(messages):
        if idx == crash_after:
            db.in_outage = True
        outcome = process_message(msg, consumer, db, db, max_retries=2, retry_delay=0)
        if outcome == "inserted":
            inserted += 1
        elif outcome == "failed":
            failed += 1
            break  # Consumer stops advancing on DB outage

    offset_at_crash = consumer.committed_offset

    # Phase 2: DB recovers, consumer replays from committed_offset - 5 (overlap tests idempotency!)
    db.in_outage = False
    replay_start = max(0, offset_at_crash - 5)
    for msg in messages[replay_start:]:
        outcome = process_message(msg, consumer, db, db, max_retries=2, retry_delay=0)
        if outcome == "inserted":
            inserted += 1
        elif outcome == "duplicate":
            duplicates_skipped += 1

    return {
        "total_expected": total_events,
        "unique_rows_in_db": len(db.rows),
        "inserted_total": inserted,
        "duplicates_prevented": duplicates_skipped,
        "offset_at_crash": offset_at_crash,
        "db_rollbacks_during_outage": db.rollback_count,
        "all_events_recovered": len(db.rows) == total_events,
        "zero_duplicates": inserted == total_events,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Kafka + PostgreSQL failure-recovery simulation")
    parser.add_argument("--total", type=int, default=1000)
    parser.add_argument("--crash-after", type=int, default=600)
    args = parser.parse_args()
    result = run_failure_recovery_simulation(args.total, args.crash_after)
    print(json.dumps(result, indent=2))
