"""Comprehensive backend v1 tests: JWT auth, watchlist CRUD, alerts, cursor pagination, volatility, cache, rate limit, WebSocket, and Prometheus metrics."""

from contextlib import contextmanager
from unittest.mock import MagicMock

from fastapi.testclient import TestClient

from api_service.auth import create_access_token, decode_access_token, hash_password, verify_password
from api_service.cache import TTLCache, cache, rate_limiter
from api_service.main import app
import api_service.v1_routes as v1

client = TestClient(app)


def _mock_db(fetchone_val=None, fetchall_val=None, rowcount=1):
    cursor = MagicMock()
    cursor.fetchone.return_value = fetchone_val
    cursor.fetchall.return_value = fetchall_val if fetchall_val is not None else []
    cursor.rowcount = rowcount

    conn = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor

    @contextmanager
    def fake_get_conn():
        yield conn

    return fake_get_conn, cursor


def test_password_hash_and_jwt_roundtrip():
    hashed = hash_password("StrongPass123!")
    assert verify_password("StrongPass123!", hashed) is True
    assert verify_password("WrongPass!", hashed) is False

    token = create_access_token(user_id=7, email="arish@example.com")
    payload = decode_access_token(token)
    assert payload["sub"] == "7"
    assert payload["email"] == "arish@example.com"


def test_auth_register_and_login(monkeypatch):
    fake_reg, _ = _mock_db(fetchone_val=(10,))
    monkeypatch.setattr(v1, "get_db_connection", fake_reg)
    res = client.post("/api/v1/auth/register", json={"email": "new@example.com", "password": "Password123!"})
    assert res.status_code == 201
    assert "access_token" in res.json()

    hashed = hash_password("Password123!")
    fake_login, _ = _mock_db(fetchone_val=(10, "new@example.com", hashed))
    monkeypatch.setattr(v1, "get_db_connection", fake_login)
    login_res = client.post("/api/v1/auth/login", json={"email": "new@example.com", "password": "Password123!"})
    assert login_res.status_code == 200
    assert login_res.json()["token_type"] == "bearer"


def test_markets_caching_and_cursor_history_and_volatility(monkeypatch):
    cache.clear()
    rows = [("bitcoin", "Bitcoin", "BTC", 95000.0, 1.5, 1.8e12, 2.5e10, "2026-12-18T12:00:00+00:00")]
    fake_conn, _ = _mock_db(fetchall_val=rows)
    monkeypatch.setattr(v1, "get_db_connection", fake_conn)

    r1 = client.get("/api/v1/markets")
    r2 = client.get("/api/v1/markets")
    assert r1.status_code == 200 and r1.json()["cached"] is False
    assert r2.status_code == 200 and r2.json()["cached"] is True

    hist_rows = [("e1", 95000.0, 2.5e10, "2026-12-18T12:00:00+00:00"), ("e2", 94000.0, 2.4e10, "2026-12-18T11:55:00+00:00")]
    fake_hist, _ = _mock_db(fetchall_val=hist_rows)
    monkeypatch.setattr(v1, "get_db_connection", fake_hist)
    hr = client.get("/api/v1/markets/bitcoin/history?limit=2")
    assert hr.status_code == 200
    assert hr.json()["next_cursor"] == "2026-12-18T11:55:00+00:00"

    vol_rows = [(90000.0, "t3"), (100000.0, "t2"), (95000.0, "t1")]  # reversed in route: 95k -> 100k -> 90k
    fake_vol, _ = _mock_db(fetchall_val=vol_rows)
    monkeypatch.setattr(v1, "get_db_connection", fake_vol)
    vr = client.get("/api/v1/markets/bitcoin/volatility")
    assert vr.status_code == 200
    assert vr.json()["max_drawdown_pct"] == -10.0


def test_watchlist_and_alerts_require_jwt(monkeypatch):
    assert client.get("/api/v1/watchlist").status_code == 401

    token = create_access_token(user_id=1, email="u@example.com")
    headers = {"Authorization": f"Bearer {token}"}

    fake_add, _ = _mock_db(fetchone_val=(42,))
    monkeypatch.setattr(v1, "get_db_connection", fake_add)
    assert client.post("/api/v1/watchlist", json={"coin_id": "solana"}, headers=headers).status_code == 201
    assert client.post("/api/v1/alerts", json={"coin_id": "bitcoin", "direction": "above", "target_price": 100000}, headers=headers).status_code == 201
    assert client.delete("/api/v1/watchlist/solana", headers=headers).status_code == 200


def test_ttl_cache_and_rate_limiter_and_metrics_and_websocket():
    local_cache = TTLCache(redis_url=None)
    local_cache.set("k1", {"v": 1}, ttl_seconds=10)
    assert local_cache.get("k1") == {"v": 1}

    old_limit = rate_limiter.max_requests
    rate_limiter.max_requests = 2
    rate_limiter.reset()
    try:
        assert rate_limiter.allow("ip-1") is True
        assert rate_limiter.allow("ip-1") is True
        assert rate_limiter.allow("ip-1") is False
    finally:
        rate_limiter.max_requests = old_limit
        rate_limiter.reset()

    m = client.get("/metrics")
    assert m.status_code == 200
    assert "crypto_api_http_requests_total" in m.text

    with client.websocket_connect("/ws/market") as ws:
        initial = ws.receive_json()
        assert "data" in initial
        ws.send_text("ping")
        assert ws.receive_json() == {"type": "pong"}
