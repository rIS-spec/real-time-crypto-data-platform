"""Backend v1 API routes: JWT Auth, Markets (cached), Volatility, Watchlist, Alerts, Anomalies, WebSocket & Metrics."""

import logging
import math

from fastapi import APIRouter, Depends, HTTPException, Query, WebSocket, WebSocketDisconnect, status
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field

from api_service.auth import create_access_token, get_current_user, hash_password, verify_password
from api_service.cache import cache, metrics
from api_service.config import get_settings
from api_service.db import get_db_connection

logger = logging.getLogger(__name__)
v1_router = APIRouter(prefix="/api/v1", tags=["Market Intelligence v1"])
ws_router = APIRouter(tags=["WebSockets & Metrics"])


class RegisterRequest(BaseModel):
    email: str = Field(min_length=5, max_length=255)
    password: str = Field(min_length=8, max_length=128)
    full_name: str | None = Field(default=None, max_length=120)


class LoginRequest(BaseModel):
    email: str
    password: str


class WatchlistRequest(BaseModel):
    coin_id: str = Field(min_length=1, max_length=50)


class AlertRequest(BaseModel):
    coin_id: str = Field(min_length=1, max_length=50)
    direction: str = Field(pattern="^(above|below)$")
    target_price: float = Field(gt=0)


# =========================================================================
# AUTH (JWT)
# =========================================================================
@v1_router.post("/auth/register", status_code=status.HTTP_201_CREATED)
def register_user(req: RegisterRequest):
    email = req.email.lower().strip()
    pw_hash = hash_password(req.password)
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO users (email, password_hash, full_name)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (email) DO NOTHING
                    RETURNING id
                    """,
                    (email, pw_hash, req.full_name),
                )
                row = cursor.fetchone()
            conn.commit()
        if not row:
            raise HTTPException(status_code=409, detail="Email already registered")
        token = create_access_token(user_id=int(row[0]), email=email)
        return {"user_id": int(row[0]), "email": email, "access_token": token, "token_type": "bearer"}
    except HTTPException:
        raise
    except Exception as exc:
        logger.error("Register failed: %s", exc)
        raise HTTPException(status_code=500, detail="Registration failed")


@v1_router.post("/auth/login")
def login_user(req: LoginRequest):
    email = req.email.lower().strip()
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT id, email, password_hash FROM users WHERE email = %s", (email,))
                row = cursor.fetchone()
        if not row or not verify_password(req.password, row[2]):
            raise HTTPException(status_code=401, detail="Invalid email or password")
        token = create_access_token(user_id=int(row[0]), email=row[1])
        return {"user_id": int(row[0]), "email": row[1], "access_token": token, "token_type": "bearer"}
    except HTTPException:
        raise
    except Exception as exc:
        logger.error("Login failed: %s", exc)
        raise HTTPException(status_code=500, detail="Login failed")


# =========================================================================
# MARKETS (Cached + Cursor Pagination + Volatility)
# =========================================================================
@v1_router.get("/markets")
def list_markets():
    settings = get_settings()
    cached = cache.get("v1:markets")
    if cached is not None:
        metrics.record_cache(hit=True)
        return {**cached, "cached": True}

    metrics.record_cache(hit=False)
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT DISTINCT ON (coin_id)
                        coin_id, coin_name, symbol, price_usd, price_change_pct_24h,
                        market_cap, volume_24h, fetched_at
                    FROM crypto_events
                    ORDER BY coin_id, fetched_at DESC
                    """
                )
                rows = cursor.fetchall()
        data = [
            {
                "coin_id": r[0],
                "coin_name": r[1],
                "symbol": r[2],
                "price_usd": float(r[3]),
                "price_change_pct_24h": float(r[4]) if r[4] is not None else None,
                "market_cap": float(r[5]) if r[5] is not None else None,
                "volume_24h": float(r[6]) if r[6] is not None else None,
                "fetched_at": str(r[7]),
            }
            for r in rows
        ]
        payload = {"success": True, "total_coins": len(data), "data": data}
        cache.set("v1:markets", payload, ttl_seconds=settings.CACHE_TTL_SECONDS)
        return {**payload, "cached": False}
    except Exception as exc:
        logger.error("Failed to list markets: %s", exc)
        raise HTTPException(status_code=503, detail="Database unavailable")


@v1_router.get("/markets/{coin_id}")
def get_market_coin(coin_id: str):
    coin = coin_id.lower().strip()
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT coin_id, coin_name, symbol, price_usd, price_change_pct_24h,
                       market_cap, volume_24h, high_24h, low_24h, fetched_at
                FROM crypto_events
                WHERE coin_id = %s
                ORDER BY fetched_at DESC
                LIMIT 1
                """,
                (coin,),
            )
            row = cursor.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail=f"Coin '{coin}' not found")
    return {
        "coin_id": row[0],
        "coin_name": row[1],
        "symbol": row[2],
        "price_usd": float(row[3]),
        "price_change_pct_24h": float(row[4]) if row[4] is not None else None,
        "market_cap": float(row[5]) if row[5] is not None else None,
        "volume_24h": float(row[6]) if row[6] is not None else None,
        "high_24h": float(row[7]) if row[7] is not None else None,
        "low_24h": float(row[8]) if row[8] is not None else None,
        "fetched_at": str(row[9]),
    }


@v1_router.get("/markets/{coin_id}/history")
def get_market_history_cursor(
    coin_id: str,
    cursor_ts: str | None = Query(default=None, description="ISO timestamp cursor (return rows strictly older)"),
    limit: int = Query(default=50, ge=1, le=500),
):
    """Cursor-based pagination for high-volume time-series history."""
    coin = coin_id.lower().strip()
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            if cursor_ts:
                cursor.execute(
                    """
                    SELECT event_id, price_usd, volume_24h, fetched_at
                    FROM crypto_events
                    WHERE coin_id = %s AND fetched_at < %s
                    ORDER BY fetched_at DESC
                    LIMIT %s
                    """,
                    (coin, cursor_ts, limit),
                )
            else:
                cursor.execute(
                    """
                    SELECT event_id, price_usd, volume_24h, fetched_at
                    FROM crypto_events
                    WHERE coin_id = %s
                    ORDER BY fetched_at DESC
                    LIMIT %s
                    """,
                    (coin, limit),
                )
            rows = cursor.fetchall()

    items = [
        {
            "event_id": r[0],
            "price_usd": float(r[1]),
            "volume_24h": float(r[2]) if r[2] is not None else None,
            "fetched_at": str(r[3]),
        }
        for r in rows
    ]
    next_cursor = items[-1]["fetched_at"] if len(items) == limit else None
    return {"coin_id": coin, "count": len(items), "next_cursor": next_cursor, "data": items}


@v1_router.get("/markets/{coin_id}/volatility")
def get_market_volatility(coin_id: str, window: int = Query(default=50, ge=5, le=500)):
    """Compute rolling volatility, return %, and maximum drawdown for a coin."""
    coin = coin_id.lower().strip()
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                SELECT price_usd, fetched_at
                FROM crypto_events
                WHERE coin_id = %s
                ORDER BY fetched_at DESC
                LIMIT %s
                """,
                (coin, window),
            )
            rows = cursor.fetchall()
    if not rows:
        raise HTTPException(status_code=404, detail=f"No history found for '{coin}'")

    prices = [float(r[0]) for r in reversed(rows)]
    returns = [(prices[i] - prices[i - 1]) / prices[i - 1] for i in range(1, len(prices)) if prices[i - 1] > 0]
    mean_ret = sum(returns) / len(returns) if returns else 0.0
    var_ret = sum((r - mean_ret) ** 2 for r in returns) / len(returns) if len(returns) > 1 else 0.0
    vol_pct = math.sqrt(var_ret) * 100.0

    peak = prices[0]
    max_dd = 0.0
    for p in prices:
        if p > peak:
            peak = p
        dd = ((p - peak) / peak) * 100.0 if peak > 0 else 0.0
        if dd < max_dd:
            max_dd = dd

    total_ret = ((prices[-1] - prices[0]) / prices[0]) * 100.0 if prices[0] > 0 else 0.0
    return {
        "coin_id": coin,
        "samples": len(prices),
        "period_return_pct": round(total_ret, 4),
        "volatility_pct": round(vol_pct, 4),
        "max_drawdown_pct": round(max_dd, 4),
        "min_price": min(prices),
        "max_price": max(prices),
    }


# =========================================================================
# WATCHLIST & ALERTS (JWT-Protected)
# =========================================================================
@v1_router.post("/watchlist", status_code=status.HTTP_201_CREATED)
def add_to_watchlist(req: WatchlistRequest, user: dict = Depends(get_current_user)):
    coin = req.coin_id.lower().strip()
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO watchlist (user_id, coin_id)
                VALUES (%s, %s)
                ON CONFLICT (user_id, coin_id) DO NOTHING
                """,
                (user["user_id"], coin),
            )
        conn.commit()
    return {"success": True, "coin_id": coin}


@v1_router.get("/watchlist")
def get_watchlist(user: dict = Depends(get_current_user)):
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT coin_id, created_at FROM watchlist WHERE user_id = %s ORDER BY created_at DESC",
                (user["user_id"],),
            )
            rows = cursor.fetchall()
    return {"user_id": user["user_id"], "coins": [{"coin_id": r[0], "added_at": str(r[1])} for r in rows]}


@v1_router.delete("/watchlist/{coin_id}")
def remove_from_watchlist(coin_id: str, user: dict = Depends(get_current_user)):
    coin = coin_id.lower().strip()
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute("DELETE FROM watchlist WHERE user_id = %s AND coin_id = %s", (user["user_id"], coin))
            deleted = cursor.rowcount
        conn.commit()
    if deleted == 0:
        raise HTTPException(status_code=404, detail=f"Coin '{coin}' not in watchlist")
    return {"success": True, "removed": coin}


@v1_router.post("/alerts", status_code=status.HTTP_201_CREATED)
def create_price_alert(req: AlertRequest, user: dict = Depends(get_current_user)):
    coin = req.coin_id.lower().strip()
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO price_alerts (user_id, coin_id, direction, target_price)
                VALUES (%s, %s, %s, %s)
                RETURNING id
                """,
                (user["user_id"], coin, req.direction, req.target_price),
            )
            alert_id = cursor.fetchone()[0]
        conn.commit()
    return {"id": int(alert_id), "coin_id": coin, "direction": req.direction, "target_price": req.target_price, "is_active": True}


@v1_router.get("/anomalies")
def v1_get_anomalies(coin_id: str | None = None, limit: int = Query(default=50, ge=1, le=500)):
    clauses = ["is_anomaly = TRUE"]
    params: list = []
    if coin_id:
        clauses.append("coin_id = %s")
        params.append(coin_id.lower().strip())
    params.append(limit)
    with get_db_connection() as conn:
        with conn.cursor() as cursor:
            cursor.execute(
                f"""
                SELECT coin_id, price_usd, anomaly_score, model_version, predicted_at
                FROM ml_predictions
                WHERE {' AND '.join(clauses)}
                ORDER BY predicted_at DESC
                LIMIT %s
                """,
                tuple(params),
            )
            rows = cursor.fetchall()
    return {
        "total": len(rows),
        "data": [
            {"coin_id": r[0], "price_usd": float(r[1]), "anomaly_score": float(r[2]) if r[2] is not None else None, "model_version": r[3], "predicted_at": str(r[4])}
            for r in rows
        ],
    }


# =========================================================================
# WEBSOCKET & PROMETHEUS METRICS
# =========================================================================
@ws_router.websocket("/ws/market")
async def websocket_market(websocket: WebSocket):
    await websocket.accept()
    try:
        cached = cache.get("v1:markets")
        await websocket.send_json(cached if cached is not None else {"status": "connected", "data": []})
        while True:
            msg = await websocket.receive_text()
            if msg.lower().strip() == "ping":
                await websocket.send_json({"type": "pong"})
    except WebSocketDisconnect:
        return


@ws_router.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics():
    return metrics.render_prometheus()
