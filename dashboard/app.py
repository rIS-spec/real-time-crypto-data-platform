"""Main entry point for the Real-Time Crypto Data Platform Streamlit Dashboard."""

import pandas as pd
import streamlit as st
from sqlalchemy import text

from dashboard.db import get_engine

st.set_page_config(
    page_title="Crypto Data Platform",
    page_icon="📈",
    layout="wide",
)

st.title("📈 Real-Time Crypto Data Platform")
st.markdown("Live cryptocurrency prices powered by CoinGecko, Kafka, Spark Structured Streaming & PostgreSQL")

st.sidebar.title("Navigation")
st.sidebar.markdown("Use the pages above to navigate between views.")

try:
    engine = get_engine()
    with engine.connect() as conn:
        total_rows = conn.execute(text("SELECT COUNT(*) FROM crypto_events")).scalar() or 0
        last_fetch = conn.execute(text("SELECT MAX(fetched_at) FROM crypto_events")).scalar()
        coin_count = conn.execute(text("SELECT COUNT(DISTINCT coin_id) FROM crypto_events")).scalar() or 0
except Exception as exc:
    st.error(f"Could not connect to PostgreSQL: {exc}")
    st.info("Ensure Postgres is running and `.env` / environment variables (`POSTGRES_HOST`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`) are set.")
    st.stop()

st.subheader("Platform Overview")
col1, col2, col3, col4 = st.columns(4)
with col1:
    st.metric("Coins Tracked", int(coin_count))
with col2:
    st.metric("Total Price Records", f"{int(total_rows):,}")
with col3:
    st.metric("Data Source", "CoinGecko")
with col4:
    st.metric("Last Updated", last_fetch.strftime("%H:%M:%S UTC") if last_fetch else "N/A")

st.divider()

st.subheader("Coins Being Tracked")
coins = {
    "Bitcoin (BTC)": "bitcoin",
    "Ethereum (ETH)": "ethereum",
    "Solana (SOL)": "solana",
    "Dogecoin (DOGE)": "dogecoin",
    "Ripple (XRP)": "ripple",
}

tabs = st.tabs(list(coins.keys()))
for tab, (label, coin_id) in zip(tabs, coins.items()):
    with tab:
        query = text("""
            SELECT price_usd, fetched_at
            FROM crypto_events
            WHERE coin_id = :coin_id
            ORDER BY fetched_at DESC
            LIMIT 50
        """)
        with engine.connect() as conn:
            df = pd.read_sql(query, conn, params={"coin_id": coin_id})

        if df.empty:
            st.info(f"No data yet for {label}. Run `python backfill.py --days 3` or start the producer.")
        else:
            latest_price = float(df.iloc[0]["price_usd"])
            fmt = f"${latest_price:,.4f}" if latest_price < 10 else f"${latest_price:,.2f}"
            st.metric(f"{label} — Latest Price", fmt)
            chart_df = df.sort_values("fetched_at")
            st.line_chart(chart_df.set_index("fetched_at")["price_usd"])

st.divider()
st.caption("Navigate using the sidebar pages: Overview · Real-Time · Pipeline Monitor · Anomaly Detection · Insights")
