"""PostgreSQL connection pooling helper for FastAPI and services."""

from contextlib import contextmanager
import logging
from typing import Generator, Optional

import psycopg2
from psycopg2.pool import ThreadedConnectionPool

from api_service.config import get_settings

logger = logging.getLogger(__name__)

_pool: Optional[ThreadedConnectionPool] = None


def init_pool() -> ThreadedConnectionPool:
    """Lazily initialize a thread-safe PostgreSQL connection pool."""
    global _pool
    if _pool is None or _pool.closed:
        settings = get_settings()
        _pool = ThreadedConnectionPool(
            minconn=settings.POSTGRES_POOL_MIN,
            maxconn=settings.POSTGRES_POOL_MAX,
            dsn=settings.POSTGRES_URL,
        )
        logger.info("PostgreSQL connection pool initialized")
    return _pool


def close_pool() -> None:
    """Close all pooled database connections on shutdown."""
    global _pool
    if _pool is not None and not _pool.closed:
        _pool.closeall()
        logger.info("PostgreSQL connection pool closed")
    _pool = None


@contextmanager
def get_db_connection() -> Generator[psycopg2.extensions.connection, None, None]:
    """Yield a pooled PostgreSQL connection and return it cleanly."""
    pool = init_pool()
    conn = pool.getconn()
    try:
        yield conn
    finally:
        if conn is not None:
            pool.putconn(conn)
