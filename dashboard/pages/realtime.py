"""Real-Time Prices page — non-blocking refresh with live PostgreSQL query."""

import time

import pandas as pd
import streamlit as st

from dashboard.db import get_connection

st.title("⚡ Real-Time Prices")
st.markdown("Latest records written to PostgreSQL `crypto_events`")

col_ctrl1, col_ctrl2 = st.columns([2, 1])
with col_ctrl1:
    auto_refresh = st.toggle("Auto-refresh", value=False)
with col_ctrl2:
    refresh_rate = st.slider("Interval (seconds)", 5, 60, 15)

if st.button("🔄 Refresh Now"):
    st.rerun()

try:
    conn = get_connection()
    try:
        query = """
            SELECT coin_name, symbol, price_usd,
                   price_change_pct_24h, fetched_at, processed_at, source
            FROM crypto_events
            ORDER BY fetched_at DESC
            LIMIT 25
        """
        df = pd.read_sql(query, conn)
    finally:
        conn.close()
except Exception as exc:
    st.error(f"Could not query live prices: {exc}")
    st.stop()

if df.empty:
    st.info("No events found in `crypto_events` yet.")
else:
    st.dataframe(df, use_container_width=True)
    st.caption(f"Last loaded: {pd.Timestamp.now(tz='UTC').strftime('%Y-%m-%d %H:%M:%S UTC')} · Rows shown: {len(df)}")

if auto_refresh:
    time.sleep(refresh_rate)
    st.rerun()
