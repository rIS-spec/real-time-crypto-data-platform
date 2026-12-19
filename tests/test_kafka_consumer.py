"""Unit tests verifying Kafka consumer offset commits, idempotency, retries, and DLQ routing."""

from types import SimpleNamespace
from unittest.mock import MagicMock

from kafka_service.consumer import determine_run_status, process_message


def _valid_message(offset=42):
    return SimpleNamespace(
        topic="crypto-events",
        partition=0,
        offset=offset,
        value={
            "coin_id": "bitcoin",
            "coin_name": "Bitcoin",
            "symbol": "BTC",
            "price_usd": 95000.0,
            "price_change_24h": 500.0,
            "price_change_pct_24h": 0.53,
            "market_cap": 1_800_000_000_000.0,
            "volume_24h": 25_000_000_000.0,
            "high_24h": 96000.0,
            "low_24h": 94000.0,
            "fetched_at": "2026-12-18T12:00:00+00:00",
        },
    )


def test_process_message_commits_db_and_kafka_offset_on_success():
    consumer = MagicMock()
    conn = MagicMock()
    cursor = MagicMock()
    cursor.rowcount = 1
    dlq = MagicMock()

    result = process_message(_valid_message(), consumer, conn, cursor, dlq_producer=dlq, retry_delay=0)

    assert result == "inserted"
    conn.commit.assert_called_once()
    consumer.commit.assert_called_once()
    dlq.send.assert_not_called()


def test_process_message_handles_duplicate_without_error():
    consumer = MagicMock()
    conn = MagicMock()
    cursor = MagicMock()
    cursor.rowcount = 0  # ON CONFLICT (event_id) DO NOTHING

    result = process_message(_valid_message(), consumer, conn, cursor, retry_delay=0)

    assert result == "duplicate"
    conn.commit.assert_called_once()
    consumer.commit.assert_called_once()


def test_process_message_does_not_commit_offset_when_db_fails_all_retries():
    consumer = MagicMock()
    conn = MagicMock()
    cursor = MagicMock()
    cursor.execute.side_effect = RuntimeError("PostgreSQL connection lost")

    result = process_message(_valid_message(), consumer, conn, cursor, max_retries=3, retry_delay=0)

    assert result == "failed"
    assert cursor.execute.call_count == 3
    assert conn.rollback.call_count == 3
    conn.commit.assert_not_called()
    consumer.commit.assert_not_called()


def test_process_message_routes_invalid_payload_to_dlq_and_commits_offset():
    bad_msg = SimpleNamespace(
        topic="crypto-events",
        partition=0,
        offset=7,
        value={"coin_id": "bitcoin", "coin_name": "Bitcoin", "symbol": "BTC", "price_usd": -100.0},
    )
    consumer = MagicMock()
    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor
    dlq = MagicMock()

    result = process_message(bad_msg, consumer, conn, cursor, dlq_producer=dlq, retry_delay=0)

    assert result == "dlq"
    dlq.send.assert_called_once()
    consumer.commit.assert_called_once()


def test_determine_run_status_reports_failures_accurately():
    assert determine_run_status(rows_saved=10, rows_failed=0) == "success"
    assert determine_run_status(rows_saved=6, rows_failed=4) == "partial"
    assert determine_run_status(rows_saved=0, rows_failed=3) == "failed"
    assert determine_run_status(rows_saved=10, rows_failed=0, fatal_error=RuntimeError("boom")) == "failed"
