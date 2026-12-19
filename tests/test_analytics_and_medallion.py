"""Tests for Bronze/Silver medallion layer, Data Analytics KPIs, ML 4-model eval, and failure recovery."""

from pathlib import Path

import pandas as pd

from dashboard.analytics import compute_coin_kpis, compute_correlation_matrix, compute_max_drawdown_pct
from ml_models.evaluate import compare_models, generate_synthetic_price_series
from ml_models.features import clean_features, engineer_features
from scripts.failure_recovery_demo import run_failure_recovery_simulation
from warehouse.medallion import promote_bronze_to_silver, write_bronze_events


def test_medallion_bronze_write_and_silver_deduplication(tmp_path: Path):
    raw_events = [
        {"coin_id": "bitcoin", "coin_name": "Bitcoin", "symbol": "BTC", "price_usd": 95000.0, "fetched_at": "2026-12-18T12:00:00+00:00"},
        {"coin_id": "bitcoin", "coin_name": "Bitcoin", "symbol": "BTC", "price_usd": 95000.0, "fetched_at": "2026-12-18T12:00:00+00:00"},  # duplicate
        {"coin_id": "ethereum", "coin_name": "Ethereum", "symbol": "ETH", "price_usd": -5.0, "fetched_at": "2026-12-18T12:00:00+00:00"},   # invalid
    ]
    bronze_path = write_bronze_events(raw_events, lake_dir=tmp_path)
    assert bronze_path.exists()

    valid, rejected = promote_bronze_to_silver(raw_events)
    assert len(valid) == 1
    assert valid[0].coin_id == "bitcoin"
    assert len(rejected) == 1


def test_failure_recovery_recovers_all_events_with_zero_duplicates():
    result = run_failure_recovery_simulation(total_events=500, crash_after=300)
    assert result["all_events_recovered"] is True
    assert result["zero_duplicates"] is True
    assert result["unique_rows_in_db"] == 500
    assert result["duplicates_prevented"] == 5
    assert result["db_rollbacks_during_outage"] > 0


def test_analytics_kpis_drawdown_and_correlations():
    assert compute_max_drawdown_pct(pd.Series([100.0, 120.0, 90.0, 110.0])) == -25.0

    ts = pd.date_range("2026-12-18", periods=6, freq="5min", tz="UTC")
    df = pd.DataFrame(
        {
            "symbol": ["BTC"] * 6 + ["ETH"] * 6,
            "price_usd": [100, 102, 104, 101, 105, 108, 10, 10.2, 10.4, 10.1, 10.5, 10.8],
            "fetched_at": list(ts) + list(ts),
        }
    )
    kpis = compute_coin_kpis(df)
    assert len(kpis) == 2
    corr = compute_correlation_matrix(df)
    assert corr.loc["BTC", "ETH"] == 1.0


def test_ml_rsi_bollinger_and_four_model_comparison():
    raw = generate_synthetic_price_series(n_rows=320)
    cleaned = clean_features(engineer_features(raw))
    assert "rsi_14" in cleaned.columns and "bb_width" in cleaned.columns and "bb_position" in cleaned.columns

    report = compare_models(raw)
    for model_key in ("rolling_zscore_baseline", "isolation_forest", "isolation_forest_stationary", "local_outlier_factor"):
        assert model_key in report
        assert "predict_latency_ms" in report[model_key]
    assert "feature_drift_zshift" in report
