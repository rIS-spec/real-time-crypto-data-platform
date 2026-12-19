"""Pipeline Monitor page — displays pipeline run history from PostgreSQL."""

import pandas as pd
import streamlit as st

from dashboard.db import get_connection

st.title("🔧 Pipeline Monitor")
st.markdown("Track all pipeline runs — success, partial, failure, and row counts")


def fetch_pipeline_logs() -> pd.DataFrame:
    conn = get_connection()
    query = """
        SELECT pipeline_name, task_name, status,
               started_at, duration_seconds, rows_processed,
               error_message
        FROM pipeline_logs
        ORDER BY started_at DESC
        LIMIT 100
    """
    try:
        return pd.read_sql(query, conn)
    finally:
        conn.close()


try:
    df = fetch_pipeline_logs()
except Exception as exc:
    st.error(f"Could not load pipeline logs: {exc}")
    st.stop()

if df.empty:
    st.info("No pipeline run logs recorded yet. Run `python -m kafka_service.producer` or trigger an Airflow DAG.")
    st.stop()

total = len(df)
success = int((df["status"] == "success").sum())
failed = int((df["status"] == "failed").sum())

col1, col2, col3 = st.columns(3)
with col1:
    st.metric("Total Runs", total)
with col2:
    st.metric("Successful", success)
with col3:
    st.metric("Failed", failed)

st.subheader("Filter by Pipeline")
pipeline_names = ["All"] + sorted(df["pipeline_name"].dropna().unique().tolist())
selected_pipeline = st.selectbox("Select pipeline", pipeline_names, key="pipeline_filter")

filtered_df = df if selected_pipeline == "All" else df[df["pipeline_name"] == selected_pipeline]


def color_status(val):
    if val == "success":
        return "background-color: #d4edda; color: #155724"
    if val == "failed":
        return "background-color: #f8d7da; color: #721c24"
    return "background-color: #fff3cd; color: #856404"


st.subheader("Pipeline Run History")
if filtered_df.empty:
    st.info("No runs match the selected filter.")
else:
    styled_df = filtered_df.style.map(color_status, subset=["status"])
    st.dataframe(styled_df, use_container_width=True)
