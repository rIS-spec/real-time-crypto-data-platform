"""Unit tests for Pydantic schemas, deterministic event IDs, and data-quality validation."""

from datetime import datetime, timezone

from pydantic import ValidationError
import pytest

from api_service.schemas import CryptoPrice, generate_event_id
from kafka_service.consumer import validate_crypto_event


def test_generate_event_id_is_deterministic_across_timezones():
    ts_utc = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
    ts_iso = "2026-12-18T12:00:00+00:00"
    assert generate_event_id("bitcoin", ts_utc) == generate_event_id("Bitcoin", ts_iso)
    assert generate_event_id("bitcoin", ts_utc) != generate_event_id("ethereum", ts_utc)


def test_crypto_price_normalizes_and_sets_event_id():
    price = CryptoPrice(
        coin_id="  Bitcoin ",
        coin_name="Bitcoin",
        symbol="btc",
        price_usd=95000.5,
        high_24h=96000.0,
        low_24h=93000.0,
        fetched_at=datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc),
    )
    assert price.coin_id == "bitcoin"
    assert price.symbol == "BTC"
    assert price.event_id is not None and len(price.event_id) == 32


def test_crypto_price_rejects_negative_or_zero_price():
    with pytest.raises(ValidationError):
        CryptoPrice(coin_id="bitcoin", coin_name="Bitcoin", symbol="BTC", price_usd=0)
    with pytest.raises(ValidationError):
        CryptoPrice(coin_id="bitcoin", coin_name="Bitcoin", symbol="BTC", price_usd=-10)


def test_crypto_price_rejects_invalid_high_low_range():
    with pytest.raises(ValidationError):
        CryptoPrice(
            coin_id="ethereum",
            coin_name="Ethereum",
            symbol="ETH",
            price_usd=3500.0,
            high_24h=3200.0,
            low_24h=3600.0,
        )


def test_validate_crypto_event_handles_bad_payloads():
    event, err = validate_crypto_event("not-a-dict")
    assert event is None
    assert "JSON object" in err

    event2, err2 = validate_crypto_event({"coin_id": "bitcoin", "price_usd": -5})
    assert event2 is None
    assert err2 is not None
