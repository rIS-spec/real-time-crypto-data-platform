"""Compare Rolling Z-score baseline, Isolation Forest (raw + stationary), and Local Outlier Factor.

Measures precision, recall, F1, false positives, prediction latency (ms), and
feature distribution drift between train and test splits.
"""

import json
from pathlib import Path
import time

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.metrics import f1_score, precision_score, recall_score
from sklearn.neighbors import LocalOutlierFactor

from ml_models.features import FEATURE_COLS, STATIONARY_FEATURE_COLS, clean_features, engineer_features


def generate_synthetic_price_series(n_rows: int = 320, base_price: float = 50000.0, seed: int = 42) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    returns = rng.normal(loc=0.0, scale=0.004, size=n_rows)
    prices = base_price * np.exp(np.cumsum(returns))
    timestamps = pd.date_range("2026-01-01", periods=n_rows, freq="5min", tz="UTC")
    volumes = rng.uniform(1e7, 5e7, size=n_rows)
    return pd.DataFrame({"coin_id": "bitcoin", "price_usd": prices, "volume_24h": volumes, "fetched_at": timestamps})


def inject_anomalies(df: pd.DataFrame, anomaly_indices: list[int], multiplier: float = 0.06) -> tuple[pd.DataFrame, np.ndarray]:
    out = df.copy().reset_index(drop=True)
    y_true = np.zeros(len(out), dtype=int)
    for idx in anomaly_indices:
        if 0 <= idx < len(out):
            sign = 1.0 if idx % 2 == 0 else -1.0
            out.loc[idx, "price_usd"] = out.loc[idx, "price_usd"] * (1.0 + sign * multiplier)
            y_true[idx] = 1
    return out, y_true


def compute_metrics(y_true: np.ndarray, y_pred: np.ndarray, latency_ms: float = 0.0) -> dict:
    return {
        "precision": round(float(precision_score(y_true, y_pred, zero_division=0)), 4),
        "recall": round(float(recall_score(y_true, y_pred, zero_division=0)), 4),
        "f1": round(float(f1_score(y_true, y_pred, zero_division=0)), 4),
        "true_positives": int(np.sum((y_pred == 1) & (y_true == 1))),
        "false_positives": int(np.sum((y_pred == 1) & (y_true == 0))),
        "false_negatives": int(np.sum((y_pred == 0) & (y_true == 1))),
        "predict_latency_ms": round(latency_ms, 3),
    }


def compute_feature_drift(train_df: pd.DataFrame, test_df: pd.DataFrame, cols: list[str]) -> dict[str, float]:
    """Normalized mean shift (|mean_test - mean_train| / std_train) per feature."""
    drift = {}
    for col in cols:
        std_train = float(train_df[col].std())
        if std_train == 0 or np.isnan(std_train):
            drift[col] = 0.0
        else:
            shift = abs(float(test_df[col].mean()) - float(train_df[col].mean())) / std_train
            drift[col] = round(shift, 4)
    return drift


def compare_models(df_raw: pd.DataFrame, z_threshold: float = 1.5, contamination: float = 0.05) -> dict:
    split = int(len(df_raw) * 0.7)
    train_raw = df_raw.iloc[:split].copy()
    test_raw = df_raw.iloc[split:].copy().reset_index(drop=True)

    spike_offsets = [15, 30, 45, 60, 72, 82]
    test_spiked, y_test_raw = inject_anomalies(test_raw, [i for i in spike_offsets if i < len(test_raw)], multiplier=0.06)

    train_feat = clean_features(engineer_features(train_raw))
    test_labeled = test_spiked.copy()
    test_labeled["is_injected"] = y_test_raw
    test_feat = clean_features(engineer_features(test_labeled))
    y_true = test_feat["is_injected"].astype(int).to_numpy()

    # 1. Rolling Z-score baseline
    t0 = time.perf_counter()
    z_pred = (test_feat["rolling_zscore"].abs() >= z_threshold).astype(int).to_numpy()
    z_ms = (time.perf_counter() - t0) * 1000.0

    # 2. Isolation Forest (all features including raw price level)
    iso_all = IsolationForest(n_estimators=100, contamination=contamination, random_state=42)
    iso_all.fit(train_feat[FEATURE_COLS])
    t0 = time.perf_counter()
    iso_all_pred = (iso_all.predict(test_feat[FEATURE_COLS]) == -1).astype(int)
    iso_all_ms = (time.perf_counter() - t0) * 1000.0

    # 3. Isolation Forest (stationary return/indicator features only)
    iso_stat = IsolationForest(n_estimators=100, contamination=contamination, random_state=42)
    iso_stat.fit(train_feat[STATIONARY_FEATURE_COLS])
    t0 = time.perf_counter()
    iso_stat_pred = (iso_stat.predict(test_feat[STATIONARY_FEATURE_COLS]) == -1).astype(int)
    iso_stat_ms = (time.perf_counter() - t0) * 1000.0

    # 4. Local Outlier Factor (novelty mode on stationary features)
    lof = LocalOutlierFactor(n_neighbors=20, contamination=contamination, novelty=True)
    lof.fit(train_feat[STATIONARY_FEATURE_COLS])
    t0 = time.perf_counter()
    lof_pred = (lof.predict(test_feat[STATIONARY_FEATURE_COLS]) == -1).astype(int)
    lof_ms = (time.perf_counter() - t0) * 1000.0

    return {
        "train_samples": len(train_feat),
        "test_samples": len(test_feat),
        "injected_anomalies": int(y_true.sum()),
        "rolling_zscore_baseline": compute_metrics(y_true, z_pred, z_ms),
        "isolation_forest": compute_metrics(y_true, iso_all_pred, iso_all_ms),
        "isolation_forest_stationary": compute_metrics(y_true, iso_stat_pred, iso_stat_ms),
        "local_outlier_factor": compute_metrics(y_true, lof_pred, lof_ms),
        "feature_drift_zshift": compute_feature_drift(train_feat, test_feat, STATIONARY_FEATURE_COLS),
    }


if __name__ == "__main__":
    report = compare_models(generate_synthetic_price_series(n_rows=320))
    out_path = Path("ml_models/evaluation_report.json")
    out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
