"""Reusable Data Analytics KPI calculations (returns, volatility, drawdown, correlations, freshness)."""

import pandas as pd


def compute_max_drawdown_pct(prices: pd.Series) -> float:
    """Largest peak-to-trough percentage decline in the series (0.0 or negative)."""
    s = pd.to_numeric(prices, errors="coerce").dropna()
    if s.empty:
        return 0.0
    running_peak = s.cummax()
    drawdowns = ((s - running_peak) / running_peak.replace(0, pd.NA)) * 100.0
    val = drawdowns.min()
    return round(float(val), 4) if pd.notna(val) else 0.0


def compute_correlation_matrix(df: pd.DataFrame) -> pd.DataFrame:
    """Pivot coin prices by timestamp and return Pearson return correlations."""
    if df.empty or df["symbol"].nunique() < 2:
        return pd.DataFrame()
    pivot = (
        df.sort_values("fetched_at")
        .pivot_table(index="fetched_at", columns="symbol", values="price_usd", aggfunc="last")
        .ffill()
        .pct_change()
        .dropna(how="all")
    )
    if pivot.empty:
        return pd.DataFrame()
    return pivot.corr().round(3)


def compute_coin_kpis(df: pd.DataFrame) -> pd.DataFrame:
    """Return summary KPI table across all tracked assets."""
    if df.empty:
        return pd.DataFrame()
    df_sorted = df.sort_values("fetched_at").copy()
    rows = []
    for symbol, g in df_sorted.groupby("symbol"):
        prices = pd.to_numeric(g["price_usd"], errors="coerce").dropna()
        if prices.empty:
            continue
        first_p, last_p = float(prices.iloc[0]), float(prices.iloc[-1])
        period_ret = ((last_p - first_p) / first_p) * 100.0 if first_p > 0 else 0.0
        vol_pct = float(prices.pct_change().std() * 100.0) if len(prices) > 2 else 0.0
        sma_5 = float(prices.tail(5).mean())
        rows.append(
            {
                "symbol": symbol,
                "latest_price": round(last_p, 4),
                "period_return_pct": round(period_ret, 3),
                "volatility_pct": round(vol_pct, 3),
                "sma_5": round(sma_5, 4),
                "max_drawdown_pct": compute_max_drawdown_pct(prices),
                "observations": int(len(prices)),
            }
        )
    return pd.DataFrame(rows).sort_values("volatility_pct", ascending=False).reset_index(drop=True)
