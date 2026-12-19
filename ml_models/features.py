"""Rich time-series feature engineering for crypto anomaly detection (parameterized SQL)."""

import numpy as np
import pandas as pd
from sqlalchemy import create_engine, text

from api_service.config import get_settings

STATIONARY_FEATURE_COLS = [
    "price_change_pct",
    "log_return",
    "rolling_zscore",
    "momentum_5",
    "rsi_14",
    "bb_width",
    "bb_position",
]

FEATURE_COLS = [
    "price_usd",
    "price_rolling_mean",
    "price_rolling_std",
    *STATIONARY_FEATURE_COLS,
]


def get_db_engine():
    settings = get_settings()
    return create_engine(settings.POSTGRES_URL)


def load_crypto_data(coin_id: str) -> pd.DataFrame:
    """Load ordered historical observations for one coin using a parameterized query."""
    engine = get_db_engine()
    query = text(
        """
        SELECT event_id, coin_id, price_usd, volume_24h, fetched_at
        FROM crypto_events
        WHERE coin_id = :coin_id
        ORDER BY fetched_at ASC
        """
    )
    with engine.connect() as conn:
        return pd.read_sql(query, conn, params={"coin_id": coin_id.lower().strip()})


def compute_rsi(prices: pd.Series, period: int = 14) -> pd.Series:
    delta = prices.diff()
    gains = delta.clip(lower=0.0).rolling(period, min_periods=1).mean()
    losses = (-delta.clip(upper=0.0)).rolling(period, min_periods=1).mean()
    rs = gains / losses.replace(0, np.nan)
    rsi = 100.0 - (100.0 / (1.0 + rs))
    return rsi.fillna(50.0)


def engineer_features(df: pd.DataFrame, window: int = 5, bb_window: int = 20) -> pd.DataFrame:
    """Compute returns, rolling volatility, momentum, RSI-14, and Bollinger Bands."""
    out = df.copy()
    out = out.sort_values("fetched_at").reset_index(drop=True)
    out["price_usd"] = pd.to_numeric(out["price_usd"], errors="coerce")

    out["price_change_pct"] = out["price_usd"].pct_change() * 100.0
    out["log_return"] = np.log(out["price_usd"] / out["price_usd"].shift(1))
    out["price_rolling_mean"] = out["price_usd"].rolling(window).mean()
    out["price_rolling_std"] = out["price_usd"].rolling(window).std()

    std_safe = out["price_rolling_std"].replace(0, np.nan)
    out["rolling_zscore"] = ((out["price_usd"] - out["price_rolling_mean"]) / std_safe).fillna(0.0)

    out["momentum_5"] = out["price_usd"] - out["price_usd"].shift(window)
    out["rsi_14"] = compute_rsi(out["price_usd"], period=14)

    bb_sma = out["price_usd"].rolling(bb_window, min_periods=window).mean()
    bb_std = out["price_usd"].rolling(bb_window, min_periods=window).std().fillna(0.0)
    out["bb_upper"] = bb_sma + 2.0 * bb_std
    out["bb_lower"] = bb_sma - 2.0 * bb_std
    band_range = (out["bb_upper"] - out["bb_lower"]).replace(0, np.nan)
    out["bb_width"] = (band_range / bb_sma.replace(0, np.nan)).fillna(0.0)
    out["bb_position"] = ((out["price_usd"] - out["bb_lower"]) / band_range).fillna(0.5)

    if "volume_24h" in out.columns:
        out["volume_24h"] = pd.to_numeric(out["volume_24h"], errors="coerce")
        out["volume_change_pct"] = out["volume_24h"].pct_change().fillna(0.0) * 100.0

    return out


def clean_features(df: pd.DataFrame) -> pd.DataFrame:
    cleaned = df.replace([np.inf, -np.inf], np.nan)
    return cleaned.dropna(subset=FEATURE_COLS).reset_index(drop=True)
