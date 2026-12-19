"""Business Insights & Market Analytics page (drawdown, correlations, volatility, freshness)."""

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.analytics import compute_coin_kpis, compute_correlation_matrix
from dashboard.db import get_connection

st.title("🧠 Business Insights & Market Analytics")

try:
    conn = get_connection()
    try:
        df = pd.read_sql(
            """
            SELECT coin_id, symbol, price_usd, market_cap, volume_24h, price_change_pct_24h, fetched_at
            FROM crypto_events
            ORDER BY fetched_at ASC
            LIMIT 5000
            """,
            conn,
        )
    finally:
        conn.close()
except Exception as exc:
    st.error(f"Could not load market analytics: {exc}")
    st.stop()

if df.empty:
    st.warning("No observations found in crypto_events yet.")
    st.stop()

df["fetched_at"] = pd.to_datetime(df["fetched_at"], utc=True)
freshness_min = (pd.Timestamp.now(tz="UTC") - df["fetched_at"].max()).total_seconds() / 60.0

st.metric("Data Freshness (minutes since last ingestion)", f"{freshness_min:.1f} min")

st.subheader("Asset Performance, Volatility & Maximum Drawdown")
kpi_df = compute_coin_kpis(df)
st.dataframe(kpi_df, use_container_width=True)

st.subheader("Return Correlation Matrix")
corr = compute_correlation_matrix(df)
if not corr.empty:
    fig = px.imshow(corr, text_auto=True, color_continuous_scale="RdBu_r", zmin=-1, zmax=1, title="Pairwise Return Correlations")
    st.plotly_chart(fig, use_container_width=True)
else:
    st.info("Need at least two coins with overlapping timestamps to compute correlations.")

st.subheader("Key Business Findings & Limitations")
if not kpi_df.empty:
    most_volatile = kpi_df.iloc[0]
    worst_dd = kpi_df.sort_values("max_drawdown_pct").iloc[0]
    st.markdown(
        f"- **Highest observed volatility:** `{most_volatile['symbol']}` ({most_volatile['volatility_pct']:.3f}% step-return std).\n"
        f"- **Steepest observed drawdown:** `{worst_dd['symbol']}` ({worst_dd['max_drawdown_pct']:.3f}% peak-to-trough).\n"
        "- **Limitations:** Metrics reflect the sampled CoinGecko ingestion cadence stored in PostgreSQL and do not represent tick-level exchange order books or investment advice."
    )
