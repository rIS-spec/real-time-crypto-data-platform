"""Real Docker chaos / kill-and-recover test for the streaming pipeline.

Repeatedly kills the running Spark consumer container mid-stream, restarts it,
and verifies PostgreSQL recovers cleanly with zero duplicate event_id values.

Usage (requires running Docker Compose stack):
    python -m scripts.chaos_kill_test --runs 5 --container spark_consumer
"""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List


def run_cmd(cmd: List[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, capture_output=True, text=True, check=False)


def count_duplicates_in_postgres() -> Dict[str, int]:
    from api_service.db import get_db_connection

    with get_db_connection() as conn:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT event_id) FROM crypto_events")
        total_rows, unique_events = cur.fetchone()
    return {
        "total_rows": int(total_rows or 0),
        "unique_event_ids": int(unique_events or 0),
        "duplicate_rows": int((total_rows or 0) - (unique_events or 0)),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Repeated docker kill recovery test")
    parser.add_argument("--runs", type=int, default=5, help="Number of kill/restart iterations")
    parser.add_argument("--container", default="spark_consumer", help="Target container name")
    parser.add_argument("--recover-wait", type=int, default=20, help="Seconds to wait after restart")
    args = parser.parse_args()

    # Preflight check so we fail cleanly if Docker is unavailable
    check = run_cmd(["docker", "inspect", args.container])
    if check.returncode != 0:
        raise SystemExit(
            f"Container '{args.container}' not running or Docker unavailable. "
            "Start the stack first with 'docker compose up -d'."
        )

    iterations = []
    for i in range(1, args.runs + 1):
        before = count_duplicates_in_postgres()
        kill_res = run_cmd(["docker", "kill", args.container])
        time.sleep(3)
        start_res = run_cmd(["docker", "start", args.container])
        time.sleep(args.recover_wait)
        after = count_duplicates_in_postgres()

        passed = (
            kill_res.returncode == 0
            and start_res.returncode == 0
            and after["duplicate_rows"] == 0
            and after["total_rows"] >= before["total_rows"]
        )
        iterations.append(
            {
                "run": i,
                "before": before,
                "after": after,
                "kill_rc": kill_res.returncode,
                "start_rc": start_res.returncode,
                "passed": passed,
            }
        )

    summary = {
        "container": args.container,
        "total_runs": args.runs,
        "passed_runs": sum(1 for r in iterations if r["passed"]),
        "all_passed": all(r["passed"] for r in iterations),
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "iterations": iterations,
    }

    out_path = Path("benchmarks/chaos_kill_report.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    if not summary["all_passed"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
