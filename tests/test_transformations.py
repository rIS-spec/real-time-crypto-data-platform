"""Transformation, benchmark CLI, and repository security hygiene tests."""

import os
from pathlib import Path
import re

from benchmarks.benchmark_1000_consumer import parse_args, percentile


def test_benchmark_defaults_start_at_offset_zero():
    args = parse_args([])
    assert args.start_offset == 0
    assert args.total_messages == 1000
    assert args.partition == 0

    custom = parse_args(["--start-offset", "10", "--total-messages", "500"])
    assert custom.start_offset == 10
    assert custom.total_messages == 500


def test_percentile_calculation():
    values = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
    assert percentile(values, 50) == 6.0
    assert percentile(values, 95) == 10.0
    assert percentile([], 95) == 0.0


def test_no_hardcoded_postgres_urls_with_passwords_in_source():
    repo_root = Path(__file__).resolve().parent.parent
    dsn_with_literal_password = re.compile(r"postgresql(?:\+psycopg2)?://[^:${\s'\"]+:[^@${\s'\"]+@")
    offenders = []

    for root, dirs, files in os.walk(repo_root):
        dirs[:] = [d for d in dirs if d not in (".git", "spark_output", "saved_models", "project_screenshots", "__pycache__")]
        for fname in files:
            if not fname.endswith((".py", ".yml", ".yaml", ".sh")):
                continue
            fpath = Path(root) / fname
            text = fpath.read_text(encoding="utf-8", errors="ignore")
            for idx, line in enumerate(text.splitlines(), 1):
                if dsn_with_literal_password.search(line):
                    offenders.append(f"{fpath.relative_to(repo_root)}:{idx}")

    assert not offenders, f"Found hardcoded database URLs with credentials: {offenders}"
