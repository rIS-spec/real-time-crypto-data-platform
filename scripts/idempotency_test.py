"""Idempotency verification test for repeated ingestion/backfill runs.

Usage:
    # Simulated in-memory verification
    python -m scripts.idempotency_test --mode simulated

    # Live PostgreSQL verification (checks crypto_events row count before/after double insert)
    python -m scripts.idempotency_test --mode live
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from typing import Dict

from api_service.schemas import CryptoPrice


def make_fixed_batch() -> list[CryptoPrice]:
    fixed_ts = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)
    return [
        CryptoPrice(
            coin_id="bitcoin",
            coin_name="Bitcoin",
            symbol="BTC",
            price_usd=65000.0,
            fetched_at=fixed_ts,
            source="idempotency_test",
        ),
        CryptoPrice(
            coin_id="ethereum",
            coin_name="Ethereum",
            symbol="ETH",
            price_usd=3200.0,
            fetched_at=fixed_ts,
            source="idempotency_test",
        ),
    ]


def run_simulated() -> Dict:
    seen: set[str] = set()
    batch = make_fixed_batch()

    inserted_run1 = 0
    for ev in batch:
        if ev.event_id not in seen:
            seen.add(ev.event_id)
            inserted_run1 += 1
    count_after_run1 = len(seen)

    inserted_run2 = 0
    for ev in batch:
        if ev.event_id not in seen:
            seen.add(ev.event_id)
            inserted_run2 += 1
    count_after_run2 = len(seen)

    delta = count_after_run2 - count_after_run1
    passed = inserted_run1 == len(batch) and inserted_run2 == 0 and delta == 0
    return {
        "mode": "simulated",
        "inserted_run1": inserted_run1,
        "inserted_run2": inserted_run2,
        "count_after_run1": count_after_run1,
        "count_after_run2": count_after_run2,
        "delta_rows": delta,
        "passed": passed,
    }


def run_live() -> Dict:
    from api_service.db import get_db_connection

    batch = make_fixed_batch()
    sql = """
        INSERT INTO crypto_events (event_id, coin_id, coin_name, symbol, price_usd, fetched_at, source)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (event_id) DO NOTHING
    """

    with get_db_connection() as conn:
        cur = conn.cursor()
        # Run 1
        for ev in batch:
            cur.execute(sql, (ev.event_id, ev.coin_id, ev.coin_name, ev.symbol, ev.price_usd, ev.fetched_at, ev.source))
        conn.commit()
        cur.execute("SELECT COUNT(*) FROM crypto_events WHERE source = 'idempotency_test'")
        count_after_run1 = cur.fetchone()[0]

        # Run 2 (duplicate replay)
        for ev in batch:
            cur.execute(sql, (ev.event_id, ev.coin_id, ev.coin_name, ev.symbol, ev.price_usd, ev.fetched_at, ev.source))
        conn.commit()
        cur.execute("SELECT COUNT(*) FROM crypto_events WHERE source = 'idempotency_test'")
        count_after_run2 = cur.fetchone()[0]

        # Clean up test rows
        cur.execute("DELETE FROM crypto_events WHERE source = 'idempotency_test'")
        conn.commit()

    delta = count_after_run2 - count_after_run1
    return {
        "mode": "live_postgres",
        "count_after_run1": count_after_run1,
        "count_after_run2": count_after_run2,
        "delta_rows": delta,
        "passed": count_after_run1 == len(batch) and delta == 0,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Verify idempotent double-run ingestion produces zero duplicate rows")
    parser.add_argument("--mode", choices=["simulated", "live"], default="simulated")
    args = parser.parse_args()
    result = run_simulated() if args.mode == "simulated" else run_live()
    print(json.dumps(result, indent=2))
    if not result["passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
