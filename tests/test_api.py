"""FastAPI endpoint tests using TestClient with mocked PostgreSQL connections."""

from contextlib import contextmanager
from datetime import datetime, timezone
from unittest.mock import MagicMock

from fastapi.testclient import TestClient

from api_service.main import app
import api_service.routes as routes

client = TestClient(app)


def _mock_db(fetchone_val=None, fetchall_val=None, side_effect=None):
    cursor = MagicMock()
    if side_effect is not None:
        cursor.execute.side_effect = side_effect
    cursor.fetchone.return_value = fetchone_val
    cursor.fetchall.return_value = fetchall_val if fetchall_val is not None else []

    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor

    @contextmanager
    def fake_get_conn():
        yield conn

    return fake_get_conn, cursor


def test_root_and_liveness_health():
    res = client.get("/")
    assert res.status_code == 200
    assert res.json()["version"] == "3.0.0"

    health = client.get("/health")
    assert health.status_code == 200
    assert health.json()["status"] == "healthy"


def test_crypto_health_ok_and_degraded(monkeypatch):
    fake_conn, _ = _mock_db(fetchone_val=(1,))
    monkeypatch.setattr(routes, "get_db_connection", fake_conn)
    res_ok = client.get("/crypto/health")
    assert res_ok.status_code == 200
    assert res_ok.json()["database"] == "connected"

    fake_fail, _ = _mock_db(side_effect=RuntimeError("DB down"))
    monkeypatch.setattr(routes, "get_db_connection", fake_fail)
    res_fail = client.get("/crypto/health")
    assert res_fail.status_code == 503
    assert res_fail.json()["detail"]["status"] == "degraded"


def test_get_live_prices_returns_validated_response(monkeypatch):
    now = datetime(2026, 12, 18, 12, 0, 0, tzinfo=timezone.utc)
    fake_rows = [
        ("evt1", "bitcoin", "Bitcoin", "BTC", 95000.0, 500.0, 0.53, 1.8e12, 2.5e10, 96000.0, 94000.0, now),
    ]
    fake_conn, _ = _mock_db(fetchall_val=fake_rows)
    monkeypatch.setattr(routes, "get_db_connection", fake_conn)

    res = client.get("/crypto/prices")
    assert res.status_code == 200
    body = res.json()
    assert body["total_coins"] == 1
    assert body["data"][0]["coin_id"] == "bitcoin"
    assert body["data"][0]["price_usd"] == 95000.0


def test_get_price_history_pagination_and_validation(monkeypatch):
    fake_rows = [
        ("evt1", "bitcoin", "Bitcoin", "BTC", 95000.0, 2.5e10, "2026-12-18T12:00:00+00:00"),
    ]
    fake_conn, cursor = _mock_db(fetchall_val=fake_rows)
    monkeypatch.setattr(routes, "get_db_connection", fake_conn)

    res = client.get("/crypto/prices/history?coin=bitcoin&limit=10&offset=5")
    assert res.status_code == 200
    body = res.json()
    assert body["limit"] == 10
    assert body["offset"] == 5
    assert body["total_records"] == 1
    assert cursor.execute.call_args[0][1] == ("bitcoin", 10, 5)

    bad = client.get("/crypto/prices/history?coin=bitcoin&limit=9999")
    assert bad.status_code == 422


def test_get_coin_price_404_when_missing(monkeypatch):
    fake_conn, _ = _mock_db(fetchone_val=None)
    monkeypatch.setattr(routes, "get_db_connection", fake_conn)

    res = client.get("/crypto/prices/nonexistent")
    assert res.status_code == 404


def test_get_anomalies_and_analytics_summary(monkeypatch):
    fake_anom = [("bitcoin", 102000.0, "anomaly", -0.1842, True, "isolation_forest_v2", "2026-12-18T12:00:00+00:00")]
    fake_conn, _ = _mock_db(fetchall_val=fake_anom)
    monkeypatch.setattr(routes, "get_db_connection", fake_conn)

    res_anom = client.get("/crypto/anomalies?coin_id=bitcoin&only_anomalies=true")
    assert res_anom.status_code == 200
    assert res_anom.json()["data"][0]["anomaly_score"] == -0.1842

    fake_summary = [("bitcoin", "BTC", 95000.0, 94500.0, 93000.0, 96000.0, 820.5, 0.53, 50, "2026-12-18T12:00:00+00:00")]
    fake_conn2, _ = _mock_db(fetchall_val=fake_summary)
    monkeypatch.setattr(routes, "get_db_connection", fake_conn2)

    res_sum = client.get("/crypto/analytics/summary")
    assert res_sum.status_code == 200
    assert res_sum.json()["data"][0]["volatility_std"] == 820.5
