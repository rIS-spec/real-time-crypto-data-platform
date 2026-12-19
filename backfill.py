"""Idempotent historical crypto price backfill script with CLI flags."""

import argparse
from datetime import datetime, timezone
import logging

import psycopg2
import requests

from api_service.config import get_settings
from api_service.schemas import CryptoPrice, generate_event_id

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def fetch_historical_coin(coin_id: str, days: int = 7) -> list[CryptoPrice]:
    settings = get_settings()
    url = f"{settings.CRYPTO_API_URL}/coins/{coin_id}/market_chart"
    params = {"vs_currency": "usd", "days": days}
    resp = requests.get(url, params=params, timeout=15)
    resp.raise_for_status()
    payload = resp.json()

    prices = payload.get("prices", [])
    volumes = dict((int(ts), val) for ts, val in payload.get("total_volumes", []))
    mcaps = dict((int(ts), val) for ts, val in payload.get("market_caps", []))

    events: list[CryptoPrice] = []
    for ts_ms, price in prices:
        if price is None or price <= 0:
            continue
        dt = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc)
        events.append(
            CryptoPrice(
                event_id=generate_event_id(coin_id, dt),
                coin_id=coin_id,
                coin_name=coin_id.title(),
                symbol={"bitcoin": "BTC", "ethereum": "ETH", "solana": "SOL", "dogecoin": "DOGE", "ripple": "XRP"}.get(coin_id, coin_id[:4].upper()),
                price_usd=float(price),
                volume_24h=float(volumes[ts_ms]) if ts_ms in volumes and volumes[ts_ms] is not None else None,
                market_cap=float(mcaps[ts_ms]) if ts_ms in mcaps and mcaps[ts_ms] is not None else None,
                fetched_at=dt,
                source="coingecko_backfill",
            )
        )
    return events


def backfill_coins(coins: list[str], days: int = 7, dry_run: bool = False) -> int:
    settings = get_settings()
    all_events: list[CryptoPrice] = []
    for coin in coins:
        logger.info("Fetching %d-day history for %s...", days, coin)
        all_events.extend(fetch_historical_coin(coin, days=days))

    if dry_run:
        logger.info("Dry run complete — fetched %d candidate events", len(all_events))
        return len(all_events)

    conn = psycopg2.connect(settings.POSTGRES_URL)
    cursor = conn.cursor()
    inserted = 0
    try:
        for ev in all_events:
            cursor.execute(
                """
                INSERT INTO crypto_events
                (event_id, coin_id, coin_name, symbol, price_usd, market_cap, volume_24h, fetched_at, source)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (event_id) DO NOTHING
                """,
                (ev.event_id, ev.coin_id, ev.coin_name, ev.symbol, ev.price_usd, ev.market_cap, ev.volume_24h, ev.fetched_at, ev.source),
            )
            inserted += cursor.rowcount
        conn.commit()
        logger.info("Backfill complete — inserted %d/%d new rows (duplicates ignored)", inserted, len(all_events))
        return inserted
    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Backfill historical crypto prices idempotently")
    parser.add_argument("--coins", nargs="+", default=get_settings().COINS)
    parser.add_argument("--days", type=int, default=7)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    backfill_coins(args.coins, days=args.days, dry_run=args.dry_run)
