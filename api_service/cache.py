"""Redis-backed cache with in-memory TTL fallback, sliding-window rate limiter, and Prometheus metrics."""

from collections import defaultdict, deque
import json
import threading
import time
from typing import Any, Optional

from api_service.config import get_settings


class TTLCache:
    """Uses Redis when REDIS_URL is reachable, otherwise falls back cleanly to in-memory TTL dict."""

    def __init__(self, redis_url: str | None = None):
        self._lock = threading.Lock()
        self._memory: dict[str, tuple[float, str]] = {}
        self._redis = None
        if redis_url:
            try:
                import redis

                client = redis.from_url(redis_url, decode_responses=True, socket_connect_timeout=1)
                client.ping()
                self._redis = client
            except Exception:
                self._redis = None

    def get(self, key: str) -> Optional[Any]:
        if self._redis is not None:
            try:
                raw = self._redis.get(key)
                return json.loads(raw) if raw is not None else None
            except Exception:
                pass
        with self._lock:
            entry = self._memory.get(key)
            if not entry:
                return None
            expires_at, raw = entry
            if time.monotonic() > expires_at:
                del self._memory[key]
                return None
            return json.loads(raw)

    def set(self, key: str, value: Any, ttl_seconds: int = 30) -> None:
        raw = json.dumps(value, default=str)
        if self._redis is not None:
            try:
                self._redis.setex(key, ttl_seconds, raw)
                return
            except Exception:
                pass
        with self._lock:
            self._memory[key] = (time.monotonic() + ttl_seconds, raw)

    def clear(self) -> None:
        with self._lock:
            self._memory.clear()


class SlidingWindowRateLimiter:
    """Simple per-client sliding-window rate limiter (requests per 60 seconds)."""

    def __init__(self, max_requests: int = 120, window_seconds: int = 60):
        self.max_requests = max_requests
        self.window_seconds = window_seconds
        self._lock = threading.Lock()
        self._hits: dict[str, deque[float]] = defaultdict(deque)

    def allow(self, client_key: str) -> bool:
        now = time.monotonic()
        cutoff = now - self.window_seconds
        with self._lock:
            q = self._hits[client_key]
            while q and q[0] <= cutoff:
                q.popleft()
            if len(q) >= self.max_requests:
                return False
            q.append(now)
            return True

    def reset(self) -> None:
        with self._lock:
            self._hits.clear()


class MetricsRegistry:
    """Minimal Prometheus-text-format metrics counter registry."""

    def __init__(self):
        self._lock = threading.Lock()
        self.http_requests_total: dict[tuple[str, str, int], int] = defaultdict(int)
        self.cache_hits_total = 0
        self.cache_misses_total = 0

    def record_request(self, method: str, path: str, status_code: int) -> None:
        with self._lock:
            self.http_requests_total[(method, path, status_code)] += 1

    def record_cache(self, hit: bool) -> None:
        with self._lock:
            if hit:
                self.cache_hits_total += 1
            else:
                self.cache_misses_total += 1

    def render_prometheus(self) -> str:
        lines = [
            "# HELP crypto_api_http_requests_total Total HTTP requests processed.",
            "# TYPE crypto_api_http_requests_total counter",
        ]
        with self._lock:
            for (method, path, status_code), count in sorted(self.http_requests_total.items()):
                lines.append(
                    f'crypto_api_http_requests_total{{method="{method}",path="{path}",status="{status_code}"}} {count}'
                )
            lines.extend([
                "# HELP crypto_api_cache_hits_total Total cache hits.",
                "# TYPE crypto_api_cache_hits_total counter",
                f"crypto_api_cache_hits_total {self.cache_hits_total}",
                "# HELP crypto_api_cache_misses_total Total cache misses.",
                "# TYPE crypto_api_cache_misses_total counter",
                f"crypto_api_cache_misses_total {self.cache_misses_total}",
            ])
        return "\n".join(lines) + "\n"


settings = get_settings()
cache = TTLCache(redis_url=settings.REDIS_URL)
rate_limiter = SlidingWindowRateLimiter(max_requests=settings.RATE_LIMIT_PER_MINUTE)
metrics = MetricsRegistry()
