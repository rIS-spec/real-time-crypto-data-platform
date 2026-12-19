"""REST API endpoints for crypto prices, history, analytics, anomalies, and pipeline health."""

import logging

from fastapi import APIRouter, HTTPException, Query

from api_service.config import get_settings
from api_service.db import get_db_connection
from api_service.schemas import (
    AnomalyRecord,
    CoinAnalyticsSummary,
    CryptoPrice,
    CryptoPriceResponse,
    PaginatedHistoryItem,
    PaginatedHistoryResponse,
)

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/crypto", tags=["Crypto"])


@router.get("/health")
def health_check():
    """Readiness check verifying PostgreSQL connectivity (returns 503 when degraded)."""
    settings = get_settings()
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT 1;")
                cursor.fetchone()
        return {
            "status": "ok",
            "service": "crypto-api",
            "database": "connected",
            "kafka": settings.KAFKA_BOOTSTRAP_SERVERS,
        }
    except Exception as exc:
        logger.error("Database readiness check failed: %s", exc)
        raise HTTPException(
            status_code=503,
            detail={
                "status": "degraded",
                "service": "crypto-api",
                "database": "disconnected",
                "kafka": settings.KAFKA_BOOTSTRAP_SERVERS,
            },
        )


@router.get("/prices", response_model=CryptoPriceResponse)
def get_live_prices():
    """Return the latest stored observation for each tracked cryptocurrency."""
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT DISTINCT ON (coin_id)
                        event_id, coin_id, coin_name, symbol, price_usd,
                        price_change_24h, price_change_pct_24h,
                        market_cap, volume_24h, high_24h, low_24h, fetched_at
                    FROM crypto_events
                    ORDER BY coin_id, fetched_at DESC
                    """
                )
                rows = cursor.fetchall()

        prices = [
            CryptoPrice(
                event_id=row[0],
                coin_id=row[1],
                coin_name=row[2] or row[1].title(),
                symbol=row[3] or row[1][:4].upper(),
                price_usd=float(row[4]),
                price_change_24h=float(row[5]) if row[5] is not None else None,
                price_change_pct_24h=float(row[6]) if row[6] is not None else None,
                market_cap=float(row[7]) if row[7] is not None else None,
                volume_24h=float(row[8]) if row[8] is not None else None,
                high_24h=float(row[9]) if row[9] is not None else None,
                low_24h=float(row[10]) if row[10] is not None else None,
                fetched_at=row[11],
            )
            for row in rows
        ]

        return CryptoPriceResponse(
            success=True,
            message="Prices fetched from database successfully",
            data=prices,
            total_coins=len(prices),
        )
    except Exception as exc:
        logger.error("Failed to fetch latest prices: %s", exc)
        raise HTTPException(status_code=503, detail="Database unavailable")


@router.get("/prices/history", response_model=PaginatedHistoryResponse)
def get_price_history(
    coin: str = Query(default="bitcoin", min_length=1, max_length=50),
    limit: int = Query(default=50, ge=1, le=500),
    offset: int = Query(default=0, ge=0),
):
    """Return paginated historical price observations for a cryptocurrency."""
    coin_clean = coin.lower().strip()
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT event_id, coin_id, coin_name, symbol, price_usd, volume_24h, fetched_at
                    FROM crypto_events
                    WHERE coin_id = %s
                    ORDER BY fetched_at DESC
                    LIMIT %s OFFSET %s
                    """,
                    (coin_clean, limit, offset),
                )
                rows = cursor.fetchall()

        results = [
            PaginatedHistoryItem(
                event_id=row[0],
                coin_id=row[1],
                coin_name=row[2],
                symbol=row[3],
                price_usd=float(row[4]),
                volume_24h=float(row[5]) if row[5] is not None else None,
                fetched_at=str(row[6]),
            )
            for row in rows
        ]

        return PaginatedHistoryResponse(
            success=True,
            coin=coin_clean,
            limit=limit,
            offset=offset,
            total_records=len(results),
            data=results,
        )
    except Exception as exc:
        logger.error("Failed to fetch history for %s: %s", coin_clean, exc)
        raise HTTPException(status_code=500, detail="Failed to fetch price history")


@router.get("/prices/{coin_id}")
def get_coin_price(coin_id: str):
    """Return the most recent price observation for a specific coin."""
    coin_clean = coin_id.lower().strip()
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT event_id, coin_id, coin_name, symbol, price_usd, fetched_at
                    FROM crypto_events
                    WHERE coin_id = %s
                    ORDER BY fetched_at DESC
                    LIMIT 1
                    """,
                    (coin_clean,),
                )
                row = cursor.fetchone()

        if not row:
            raise HTTPException(
                status_code=404,
                detail=f"Coin '{coin_clean}' not found in database",
            )

        return {
            "event_id": row[0],
            "coin_id": row[1],
            "coin_name": row[2],
            "symbol": row[3],
            "price_usd": float(row[4]),
            "fetched_at": str(row[5]),
        }
    except HTTPException:
        raise
    except Exception as exc:
        logger.error("Failed to fetch coin %s: %s", coin_clean, exc)
        raise HTTPException(status_code=500, detail="Failed to fetch coin price")


@router.get("/anomalies")
def get_anomalies(
    coin_id: str | None = Query(default=None, max_length=50),
    only_anomalies: bool = Query(default=True),
    limit: int = Query(default=50, ge=1, le=500),
):
    """Return ML anomaly detection predictions stored in ml_predictions."""
    clauses = []
    params = []

    if coin_id:
        clauses.append("coin_id = %s")
        params.append(coin_id.lower().strip())
    if only_anomalies:
        clauses.append("is_anomaly = TRUE")

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(limit)

    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    f"""
                    SELECT coin_id, price_usd, prediction, anomaly_score,
                           is_anomaly, model_version, predicted_at
                    FROM ml_predictions
                    {where_sql}
                    ORDER BY predicted_at DESC
                    LIMIT %s
                    """,
                    tuple(params),
                )
                rows = cursor.fetchall()

        records = [
            AnomalyRecord(
                coin_id=row[0],
                price_usd=float(row[1]),
                prediction=row[2],
                anomaly_score=float(row[3]) if row[3] is not None else None,
                is_anomaly=bool(row[4]),
                model_version=row[5],
                predicted_at=str(row[6]),
            )
            for row in rows
        ]
        return {
            "success": True,
            "total_records": len(records),
            "data": [r.model_dump() for r in records],
        }
    except Exception as exc:
        logger.error("Failed to fetch anomalies: %s", exc)
        raise HTTPException(status_code=500, detail="Failed to fetch anomaly records")


@router.get("/analytics/summary")
def get_analytics_summary():
    """Return per-coin summary metrics including volatility and freshness."""
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    WITH ranked AS (
                        SELECT coin_id, symbol, price_usd, price_change_pct_24h, fetched_at,
                               ROW_NUMBER() OVER (PARTITION BY coin_id ORDER BY fetched_at DESC) AS rn
                        FROM crypto_events
                    )
                    SELECT
                        e.coin_id,
                        MAX(CASE WHEN r.rn = 1 THEN r.symbol END) AS symbol,
                        MAX(CASE WHEN r.rn = 1 THEN r.price_usd END) AS latest_price,
                        AVG(e.price_usd) AS avg_price,
                        MIN(e.price_usd) AS min_price,
                        MAX(e.price_usd) AS max_price,
                        COALESCE(STDDEV_SAMP(e.price_usd), 0) AS volatility_std,
                        MAX(CASE WHEN r.rn = 1 THEN r.price_change_pct_24h END) AS latest_change_pct_24h,
                        COUNT(*) AS sample_count,
                        MAX(e.fetched_at) AS last_updated
                    FROM crypto_events e
                    LEFT JOIN ranked r ON e.coin_id = r.coin_id AND r.rn = 1
                    GROUP BY e.coin_id
                    ORDER BY e.coin_id
                    """
                )
                rows = cursor.fetchall()

        summaries = [
            CoinAnalyticsSummary(
                coin_id=row[0],
                symbol=row[1],
                latest_price=float(row[2]),
                avg_price=round(float(row[3]), 8),
                min_price=float(row[4]),
                max_price=float(row[5]),
                volatility_std=round(float(row[6]), 8) if row[6] is not None else None,
                latest_change_pct_24h=float(row[7]) if row[7] is not None else None,
                sample_count=int(row[8]),
                last_updated=str(row[9]),
            )
            for row in rows
        ]
        return {
            "success": True,
            "total_coins": len(summaries),
            "data": [s.model_dump() for s in summaries],
        }
    except Exception as exc:
        logger.error("Failed to fetch analytics summary: %s", exc)
        raise HTTPException(status_code=500, detail="Failed to fetch analytics summary")


@router.get("/pipeline/status")
def get_pipeline_status(limit: int = Query(default=20, ge=1, le=100)):
    """Return recent pipeline run logs and total data-quality failures."""
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT pipeline_name, task_name, status, rows_processed,
                           rows_failed, duration_seconds, error_message, finished_at
                    FROM pipeline_logs
                    ORDER BY id DESC
                    LIMIT %s
                    """,
                    (limit,),
                )
                runs = cursor.fetchall()
                cursor.execute("SELECT COUNT(*) FROM data_quality_logs")
                dq_count_row = cursor.fetchone()
                dq_failures = int(dq_count_row[0]) if dq_count_row else 0

        return {
            "success": True,
            "data_quality_failures": dq_failures,
            "runs": [
                {
                    "pipeline_name": r[0],
                    "task_name": r[1],
                    "status": r[2],
                    "rows_processed": r[3],
                    "rows_failed": r[4],
                    "duration_seconds": float(r[5]) if r[5] is not None else None,
                    "error_message": r[6],
                    "finished_at": str(r[7]) if r[7] is not None else None,
                }
                for r in runs
            ],
        }
    except Exception as exc:
        logger.error("Failed to fetch pipeline status: %s", exc)
        raise HTTPException(status_code=500, detail="Failed to fetch pipeline status")
