"""Market Overview page — displays latest prices (not max), volatility, and data freshness."""

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.db import get_connection

st.title("📊 Market Overview")


def fetch_latest_prices() -> pd.DataFrame:
    conn = get_connection()
    query = """
        SELECT coin_name, symbol, price_usd,
               price_change_pct_24h, market_cap, volume_24h, fetched_at
        FROM crypto_events
        ORDER BY fetched_at DESC
        LIMIT 500
    """
    try:
        return pd.read_sql(query, conn)
    finally:
        conn.close()


def fetch_price_history(coin_symbol: str) -> pd.DataFrame:
    conn = get_connection()
    query = """
        SELECT fetched_at, price_usd
        FROM crypto_events
        WHERE symbol = %s
        ORDER BY fetched_at ASC
    """
    try:
        return pd.read_sql(query, conn, params=(coin_symbol,))
    finally:
        conn.close()


df = fetch_latest_prices()
if df.empty:
    st.warning("No crypto data found yet. Run the producer and consumer to populate crypto_events.")
    st.stop()

df["fetched_at"] = pd.to_datetime(df["fetched_at"], utc=True)

# Data freshness banner
latest_ts = df["fetched_at"].max()
age_minutes = (pd.Timestamp.now(tz="UTC") - latest_ts).total_seconds() / 60.0
st.caption(f"Last observation ingested: {latest_ts.strftime('%Y-%m-%d %H:%M:%S UTC')} ({age_minutes:.1f} min ago)")

# Current Prices (latest observation per coin — fixes ADA->XRP and max()->latest bugs)
st.subheader("Current Prices")
cols = st.columns(5)
coins_order = ["BTC", "ETH", "SOL", "DOGE", "XRP"]
latest_df = df.sort_values("fetched_at").groupby("symbol", as_index=False).last()

for i, symbol in enumerate(coins_order):
    coin_row = latest_df[latest_df["symbol"] == symbol]
    if not coin_row.empty:
        row = coin_row.iloc[0]
        delta = f"{row['price_change_pct_24h']:.2f}%" if pd.notna(row["price_change_pct_24h"]) else "N/A"
        with cols[i]:
            st.metric(label=row["coin_name"], value=f"${row['price_usd']:,.4f}" if row["price_usd"] < 10 else f"${row['price_usd']:,.2f}", delta=delta)

st.subheader("Search Coin")
search = st.text_input("Enter coin name or symbol", "")
if search:
    search_df = df[
        df["coin_name"].str.contains(search, case=False, na=False)
        | df["symbol"].str.contains(search, case=False, na=False)
    ]
    if not search_df.empty:
        st.dataframe(search_df, use_container_width=True)
    else:
        st.warning(f"No coin found for: {search}")

st.subheader("Current Price Comparison (Latest Observation)")
fig = px.bar(
    latest_df,
    x="symbol",
    y="price_usd",
    title="Latest Price by Coin (USD)",
    color="symbol",
    labels={"price_usd": "Latest Price (USD)", "symbol": "Coin"},
)
st.plotly_chart(fig, use_container_width=True)

st.subheader("Price History")
selected_coin = st.selectbox("Select a coin", coins_order)
history_df = fetch_price_history(selected_coin)
if not history_df.empty:
    fig2 = px.line(
        history_df,
        x="fetched_at",
        y="price_usd",
        title=f"{selected_coin} Price History",
        labels={"fetched_at": "Time (UTC)", "price_usd": "Price (USD)"},
    )
    st.plotly_chart(fig2, use_container_width=True)
else:
    st.warning("No price history found for this coin.")

st.subheader("Price Statistics & Volatility")
time_filter = st.selectbox("Select time range", ["All Time", "Today", "Last 24 Hours"], key="stats_filter")
now_utc = pd.Timestamp.now(tz="UTC")

if time_filter == "Today":
    df_filtered = df[df["fetched_at"].dt.date == now_utc.date()]
elif time_filter == "Last 24 Hours":
    df_filtered = df[df["fetched_at"] >= now_utc - pd.Timedelta(hours=24)]
else:
    df_filtered = df

if not df_filtered.empty:
    stats_df = df_filtered.groupby("symbol")["price_usd"].agg(["min", "max", "mean", "std"]).reset_index()
    stats_df.columns = ["Symbol", "Min Price", "Max Price", "Avg Price", "Volatility (Std)"]
    stats_df["Volatility (Std)"] = stats_df["Volatility (Std)"].fillna(0.0).round(4)
    st.dataframe(
        stats_df.style.format({
            "Min Price": "${:,.4f}",
            "Max Price": "${:,.4f}",
            "Avg Price": "${:,.4f}",
            "Volatility (Std)": "${:,.4f}",
        }),
        use_container_width=True,
    )
else:
    st.info("No records match the selected time range.")
