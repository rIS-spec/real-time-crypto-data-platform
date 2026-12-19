"""FastAPI application entrypoint for the Real-Time Crypto Market Intelligence Platform (v3.0)."""

from contextlib import asynccontextmanager
from datetime import datetime, timezone
import logging

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from api_service.cache import metrics, rate_limiter
from api_service.config import get_settings
from api_service.db import close_pool
from api_service.routes import router
from api_service.v1_routes import v1_router, ws_router

settings = get_settings()
logging.basicConfig(level=getattr(logging, settings.LOG_LEVEL.upper(), logging.INFO))
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting Real-Time Crypto Market Intelligence Platform v3.0 (env=%s)", settings.ENVIRONMENT)
    logger.info("Kafka broker: %s | Topic: %s", settings.KAFKA_BOOTSTRAP_SERVERS, settings.KAFKA_TOPIC_CRYPTO)
    yield
    close_pool()
    logger.info("Shutting down Crypto Data Platform cleanly")


app = FastAPI(
    title="Real-Time Crypto Market Intelligence Platform",
    description="Fault-tolerant Kafka + PostgreSQL + PySpark + ML Anomaly Detection + Auth/Alerts API",
    version="3.0.0",
    docs_url="/docs",
    redoc_url="/redoc",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST", "DELETE"],
    allow_headers=["*"],
)


@app.middleware("http")
async def rate_limit_and_metrics_middleware(request: Request, call_next):
    client_ip = request.client.host if request.client else "unknown"
    if request.url.path.startswith("/api/v1/") and not rate_limiter.allow(client_ip):
        metrics.record_request(request.method, request.url.path, 429)
        return JSONResponse(status_code=429, content={"detail": "Rate limit exceeded. Try again shortly."})

    response = await call_next(request)
    metrics.record_request(request.method, request.url.path, response.status_code)
    return response


app.include_router(router)
app.include_router(v1_router)
app.include_router(ws_router)


@app.get("/")
def root():
    return {
        "message": "Crypto Market Intelligence Platform is running!",
        "docs": "/docs",
        "version": "3.0.0",
    }


@app.get("/health")
def health_check():
    """Lightweight liveness check for Docker / load balancers."""
    return {
        "status": "healthy",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": "Crypto Market Intelligence Platform",
    }


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    logger.error("Unhandled error on %s: %s", request.url.path, exc)
    detail = str(exc) if settings.ENVIRONMENT == "development" else "Internal server error"
    return JSONResponse(status_code=500, content={"success": False, "error": detail})
