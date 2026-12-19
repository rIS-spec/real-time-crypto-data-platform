"""Public snapshot only. Start with uvicorn api_service.demo:app."""
from contextlib import asynccontextmanager

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse

from api_service.cache import rate_limiter
from api_service.db import close_pool, get_db_connection
from api_service import v1_routes as markets

MODEL = 'iforest_hourly_walk_v1'


@asynccontextmanager
async def lifespan(app):
    yield
    close_pool()


app = FastAPI(
    title='Crypto Market Intelligence | Historical Demo',
    version='3.0.0',
    description=('Read-only snapshot through 18 December 2026 UTC. The Kafka and Spark '
                 'pipeline runs locally. Missing 24-hour changes are unavailable. '
                 'Anomaly scores below zero flag observations for review.'),
    lifespan=lifespan,
)


@app.middleware('http')
async def limit(request: Request, call_next):
    if request.url.path.startswith('/api/') and not rate_limiter.allow(
            request.client.host if request.client else 'unknown'):
        return JSONResponse({'detail': 'Rate limit exceeded'}, status_code=429)
    return await call_next(request)


@app.get('/')
def root():
    return {'version': app.version, 'mode': 'historical snapshot', 'docs': '/docs',
            'snapshot_date_utc': '2026-12-18'}


@app.get('/health')
def health():
    return {'status': 'healthy'}


@app.get('/crypto/health')
def readiness():
    try:
        with get_db_connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT current_user, current_setting('transaction_read_only')")
            if cur.fetchone() == ('crypto_demo_reader', 'on'):
                cur.execute('SELECT 1 FROM public.crypto_events LIMIT 1')
                if cur.fetchone():
                    return {'status': 'ok', 'database': 'connected', 'mode': 'snapshot'}
    except Exception:
        pass
    return JSONResponse({'status': 'unavailable'}, status_code=503)


@app.middleware('http')
async def require_reader(request: Request, call_next):
    if request.url.path.startswith('/api/'):
        from api_service.config import get_settings
        settings = get_settings()
        if settings.POSTGRES_USER != 'crypto_demo_reader' or settings.DATABASE_URL_OVERRIDE:
            return JSONResponse({'detail': 'Demo database configuration required'}, status_code=503)
    return await call_next(request)


# Register individual GET handlers only, excluding auth, logs and user data.
for path, handler in [
    ('', markets.list_markets),
    ('/{coin_id}', markets.get_market_coin),
    ('/{coin_id}/history', markets.get_market_history_cursor),
    ('/{coin_id}/volatility', markets.get_market_volatility),
]:
    app.add_api_route('/api/v1/markets'+path, handler, methods=['GET'], tags=['Markets'])


@app.get('/api/v1/anomalies', tags=['Anomalies'])
def historical_flags(coin_id: str | None = None, limit: int = Query(50, ge=1, le=500)):
    """Historical flags. predicted_at is the event time used in this demo."""
    coin = coin_id.strip().lower() if coin_id else None
    with get_db_connection() as conn, conn.cursor() as cur:
        cur.execute("""SELECT coin_id, price_usd, anomaly_score, model_version, predicted_at
                       FROM public.ml_predictions
                       WHERE model_version=%s AND is_anomaly IS TRUE
                       AND (%s IS NULL OR coin_id=%s)
                       ORDER BY predicted_at DESC,source_event_id LIMIT %s""",
                    (MODEL, coin, coin, limit))
        data = [dict(coin_id=r[0], price_usd=float(r[1]), anomaly_score=float(r[2]),
                     model_version=r[3], predicted_at=str(r[4])) for r in cur.fetchall()]
    return {'total': len(data), 'data': data}
