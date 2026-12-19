"""Bronze / Silver / Gold medallion lake writer (local JSONL + optional S3 upload)."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
from typing import Any

from api_service.schemas import CryptoPrice

DEFAULT_LAKE_DIR = Path(os.environ.get("DATA_LAKE_DIR", "data_lake"))


def write_bronze_events(
    raw_events: list[dict[str, Any]],
    lake_dir: Path | str = DEFAULT_LAKE_DIR,
    source: str = "coingecko",
) -> Path:
    """Persist unmodified raw events partitioned by ingestion date (Bronze layer)."""
    now = datetime.now(timezone.utc)
    partition_dir = Path(lake_dir) / "bronze" / f"source={source}" / f"dt={now.strftime('%Y-%m-%d')}"
    partition_dir.mkdir(parents=True, exist_ok=True)
    out_path = partition_dir / f"events_{now.strftime('%H%M%S_%f')}.jsonl"

    with out_path.open("w", encoding="utf-8") as fh:
        for evt in raw_events:
            fh.write(json.dumps(evt, default=str) + "\n")
    return out_path


def promote_bronze_to_silver(bronze_events: list[dict[str, Any]]) -> tuple[list[CryptoPrice], list[dict[str, Any]]]:
    """Validate and deduplicate raw Bronze records into Silver CryptoPrice objects."""
    seen_ids: set[str] = set()
    valid: list[CryptoPrice] = []
    rejected: list[dict[str, Any]] = []

    for raw in bronze_events:
        try:
            event = CryptoPrice.model_validate(raw)
        except Exception as exc:
            rejected.append({"raw": raw, "error": str(exc)})
            continue

        if event.event_id in seen_ids:
            continue
        seen_ids.add(event.event_id)
        valid.append(event)

    return valid, rejected


def maybe_upload_to_s3(local_path: Path, s3_prefix: str = "bronze") -> str | None:
    """Upload a medallion artifact to S3 when S3_BUCKET_NAME is configured."""
    bucket = os.environ.get("S3_BUCKET_NAME")
    if not bucket:
        return None
    import boto3

    s3_key = f"{s3_prefix}/{local_path.name}"
    boto3.client("s3").upload_file(str(local_path), bucket, s3_key)
    return f"s3://{bucket}/{s3_key}"
