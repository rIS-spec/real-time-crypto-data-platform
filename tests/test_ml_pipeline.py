"""Unit tests for ML feature engineering, baseline evaluation, and idempotent prediction rows."""

import numpy as np
import pandas as pd

from ml_models.evaluate import compare_models, generate_synthetic_price_series
from ml_models.features import FEATURE_COLS, clean_features, engineer_features
from ml_models.predict import build_prediction_rows


def test_feature_engineering_produces_clean_columns_without_mutating_input():
    raw = generate_synthetic_price_series(n_rows=40)
    original_cols = list(raw.columns)

    engineered = engineer_features(raw)
    cleaned = clean_features(engineered)

    assert list(raw.columns) == original_cols
    for col in FEATURE_COLS:
        assert col in cleaned.columns
        assert not cleaned[col].isna().any()
        assert np.isfinite(cleaned[col]).all()


def test_compare_models_reports_valid_metrics_for_baseline_and_isolation_forest():
    df = generate_synthetic_price_series(n_rows=320)
    report = compare_models(df)

    assert report["injected_anomalies"] > 0
    for key in ("rolling_zscore_baseline", "isolation_forest"):
        metrics = report[key]
        assert 0.0 <= metrics["precision"] <= 1.0
        assert 0.0 <= metrics["recall"] <= 1.0
        assert 0.0 <= metrics["f1"] <= 1.0
        assert metrics["true_positives"] + metrics["false_negatives"] == report["injected_anomalies"]


def test_build_prediction_rows_uses_deterministic_source_event_id():
    df = pd.DataFrame(
        {
            "coin_id": ["bitcoin", "bitcoin"],
            "price_usd": [95000.0, 96000.0],
            "anomaly_score": [0.123456, -0.234567],
            "is_anomaly": [False, True],
            "fetched_at": [
                pd.Timestamp("2026-12-18T12:00:00Z"),
                pd.Timestamp("2026-12-18T12:05:00Z"),
            ],
        }
    )
    run_1 = build_prediction_rows("bitcoin", df)
    run_2 = build_prediction_rows("bitcoin", df)

    assert [r[0] for r in run_1] == [r[0] for r in run_2]
    assert run_1[1][3] == "anomaly"
    assert run_1[1][4] == -0.234567
