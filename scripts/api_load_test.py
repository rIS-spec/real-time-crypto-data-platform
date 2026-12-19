"""Zero-dependency HTTP load test for FastAPI endpoints (RPS + p50/p95/p99 latency).

Usage:
    python -m scripts.api_load_test --url http://localhost:8000/api/v1/markets --requests 200 --concurrency 10
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Tuple

from scripts.load_test_kafka import percentile


def hit_endpoint(url: str, timeout: float) -> Tuple[bool, float]:
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp:
            _ = resp.read()
            ok = 200 <= resp.status < 400
    except (urllib.error.URLError, TimeoutError, OSError):
        ok = False
    return ok, (time.perf_counter() - t0) * 1000.0


def main() -> None:
    parser = argparse.ArgumentParser(description="Concurrent HTTP load test for FastAPI")
    parser.add_argument("--url", default="http://localhost:8000/api/v1/markets")
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--concurrency", type=int, default=10)
    parser.add_argument("--timeout", type=float, default=5.0)
    args = parser.parse_args()

    latencies = []
    ok_count = 0
    err_count = 0

    wall_start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [pool.submit(hit_endpoint, args.url, args.timeout) for _ in range(args.requests)]
        for fut in concurrent.futures.as_completed(futures):
            ok, ms = fut.result()
            latencies.append(ms)
            if ok:
                ok_count += 1
            else:
                err_count += 1
    wall_elapsed = max(time.perf_counter() - wall_start, 1e-6)

    report = {
        "url": args.url,
        "requests": args.requests,
        "concurrency": args.concurrency,
        "success": ok_count,
        "errors": err_count,
        "error_rate_pct": round((err_count / max(args.requests, 1)) * 100.0, 2),
        "elapsed_seconds": round(wall_elapsed, 3),
        "rps": round(args.requests / wall_elapsed, 2),
        "latency_p50_ms": percentile(latencies, 50),
        "latency_p95_ms": percentile(latencies, 95),
        "latency_p99_ms": percentile(latencies, 99),
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }

    out_path = Path("benchmarks/api_load_report.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2), encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
