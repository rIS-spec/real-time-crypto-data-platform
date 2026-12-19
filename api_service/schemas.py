"""Pydantic schemas and deterministic event ID helpers for crypto data."""

from datetime import datetime, timezone
import hashlib
from typing import List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


def generate_event_id(coin_id: str, fetched_at: datetime | str) -> str:
    """Create a deterministic SHA-256 event ID for idempotent ingestion.

    Replaying the exact same (coin_id, fetched_at) observation produces the
    exact same event_id, so PostgreSQL ON CONFLICT (event_id) DO NOTHING
    safely prevents duplicates during retries, restarts, or backfills.
    """
    if isinstance(fetched_at, datetime):
        ts_utc = (
            fetched_at.astimezone(timezone.utc)
            if fetched_at.tzinfo is not None
            else fetched_at.replace(tzinfo=timezone.utc)
        )
        ts_str = ts_utc.isoformat()
    else:
        ts_str = str(fetched_at).strip()

    raw_key = f"{coin_id.lower().strip()}:{ts_str}"
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()[:32]


class CryptoPrice(BaseModel):
    event_id: Optional[str] = Field(default=None, max_length=64)
    coin_id: str = Field(min_length=1, max_length=50)
    coin_name: str = Field(min_length=1, max_length=100)
    symbol: str = Field(min_length=1, max_length=10)
    price_usd: float = Field(gt=0)
    price_change_24h: Optional[float] = None
    price_change_pct_24h: Optional[float] = None
    market_cap: Optional[float] = Field(default=None, ge=0)
    volume_24h: Optional[float] = Field(default=None, ge=0)
    high_24h: Optional[float] = Field(default=None, gt=0)
    low_24h: Optional[float] = Field(default=None, gt=0)
    fetched_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    source: str = Field(default="coingecko", max_length=50)

    model_config = ConfigDict(from_attributes=True)

    @field_validator("symbol")
    @classmethod
    def symbol_must_be_uppercase(cls, v: str) -> str:
        return v.upper().strip()

    @field_validator("coin_id")
    @classmethod
    def coin_id_must_be_lowercase(cls, v: str) -> str:
        return v.lower().strip()

    @model_validator(mode="after")
    def validate_price_range_and_event_id(self) -> "CryptoPrice":
        if (
            self.high_24h is not None
            and self.low_24h is not None
            and self.high_24h < self.low_24h
        ):
            raise ValueError("high_24h cannot be less than low_24h")

        if not self.event_id:
            self.event_id = generate_event_id(self.coin_id, self.fetched_at)
        return self


class CryptoPriceResponse(BaseModel):
    success: bool = True
    message: str = "Data fetched successfully"
    data: List[CryptoPrice]
    total_coins: int


class PaginatedHistoryItem(BaseModel):
    event_id: Optional[str] = None
    coin_id: str
    coin_name: Optional[str] = None
    symbol: Optional[str] = None
    price_usd: float
    volume_24h: Optional[float] = None
    fetched_at: str


class PaginatedHistoryResponse(BaseModel):
    success: bool = True
    coin: str
    limit: int
    offset: int
    total_records: int
    data: List[PaginatedHistoryItem]


class AnomalyRecord(BaseModel):
    coin_id: str
    price_usd: float
    prediction: str
    anomaly_score: Optional[float] = None
    is_anomaly: bool
    model_version: Optional[str] = None
    predicted_at: str


class CoinAnalyticsSummary(BaseModel):
    coin_id: str
    symbol: Optional[str] = None
    latest_price: float
    avg_price: float
    min_price: float
    max_price: float
    volatility_std: Optional[float] = None
    latest_change_pct_24h: Optional[float] = None
    sample_count: int
    last_updated: str


class PipelineLog(BaseModel):
    pipeline_name: str = Field(min_length=1)
    task_name: str = Field(min_length=1)
    status: Literal["running", "success", "partial", "failed"]
    rows_processed: int = Field(default=0, ge=0)
    error_message: Optional[str] = None
    dag_run_id: Optional[str] = None
