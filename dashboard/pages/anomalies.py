"""Anomaly Detection page — displays Isolation Forest scores clearly as anomaly_score."""

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.db import get_engine

st.title("🚨 Anomaly Detection")
st.markdown(
    "Isolation Forest model detecting unusual crypto price movements. "
    "Note: `anomaly_score` is the raw decision function output (lower = more abnormal), not a probability."
)

try:
    engine = get_engine()
    query = """
        SELECT coin_id, price_usd, prediction, anomaly_score, is_anomaly, model_version, predicted_at
        FROM ml_predictions
        ORDER BY predicted_at ASC
    """
    df = pd.read_sql(query, engine)
except Exception as exc:
    st.error(f"Could not load anomaly predictions: {exc}")
    st.stop()

if df.empty or df["coin_id"].nunique() == 0:
    st.warning("No prediction data found yet — run `python -m ml_models.predict` to populate `ml_predictions`.")
    st.stop()

df["is_anomaly"] = df["is_anomaly"].fillna(False).astype(bool)

st.subheader("Anomaly Summary by Coin")
summary = df.groupby("coin_id").agg(
    total=("coin_id", "count"),
    anomalies=("is_anomaly", "sum"),
).reset_index()
summary["anomaly_pct"] = (summary["anomalies"] / summary["total"] * 100).round(2)
st.dataframe(summary, use_container_width=True)

st.subheader("Price Chart with Anomalies Highlighted")
coin = st.selectbox("Select Coin", sorted(df["coin_id"].unique()))
coin_df = df[df["coin_id"] == coin].copy()
coin_df["status"] = coin_df["is_anomaly"].map({True: "Anomaly", False: "Normal"})

fig = px.scatter(
    coin_df,
    x="predicted_at",
    y="price_usd",
    color="status",
    hover_data=["anomaly_score", "model_version"],
    color_discrete_map={"Anomaly": "red", "Normal": "green"},
    title=f"{coin.capitalize()} Price — Anomalies Highlighted",
    labels={"predicted_at": "Time (UTC)", "price_usd": "Price (USD)"},
)
st.plotly_chart(fig, use_container_width=True)

st.subheader("Anomaly Details")
anomalies_only = coin_df[coin_df["is_anomaly"]][
    ["coin_id", "price_usd", "anomaly_score", "model_version", "predicted_at"]
].reset_index(drop=True)
st.dataframe(anomalies_only, use_container_width=True)
