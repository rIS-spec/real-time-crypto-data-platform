"""Idempotent ML anomaly prediction script saving anomaly_score (not probability) to PostgreSQL."""

from datetime import datetime, timezone
import os
import pickle

import psycopg2

from api_service.config import get_settings
from api_service.schemas import generate_event_id
from ml_models.features import FEATURE_COLS, clean_features, engineer_features, load_crypto_data

COINS = ["bitcoin", "ethereum", "solana", "dogecoin", "ripple"]
MODEL_DIR = "ml_models/saved_models"
MODEL_VERSION = "isolation_forest_v2"


def build_prediction_rows(coin_id: str, df_scored, model_version: str = MODEL_VERSION) -> list[tuple]:
    """Build deterministic tuples ready for idempotent upsert into ml_predictions."""
    rows = []
    for _, row in df_scored.iterrows():
        source_event_id = row.get("event_id")
        if not source_event_id:
            source_event_id = generate_event_id(coin_id, row["fetched_at"])

        is_anomaly = bool(row["is_anomaly"])
        rows.append(
            (
                str(source_event_id),
                coin_id,
                float(row["price_usd"]),
                "anomaly" if is_anomaly else "normal",
                round(float(row["anomaly_score"]), 6),
                is_anomaly,
                model_version,
                datetime.now(timezone.utc),
            )
        )
    return rows


def run_predictions() -> int:
    settings = get_settings()
    conn = psycopg2.connect(settings.POSTGRES_URL)
    cursor = conn.cursor()
    total_inserted = 0

    try:
        for coin in COINS:
            model_path = os.path.join(MODEL_DIR, f"{coin}_model.pkl")
            if not os.path.exists(model_path):
                print(f"Skipping {coin}: model not found at {model_path}")
                continue

            with open(model_path, "rb") as fh:
                model = pickle.load(fh)

            df = load_crypto_data(coin)
            df_clean = clean_features(engineer_features(df))
            if df_clean.empty:
                continue

            X = df_clean[FEATURE_COLS]
            df_clean["anomaly_score"] = model.decision_function(X)
            df_clean["is_anomaly"] = model.predict(X) == -1

            rows = build_prediction_rows(coin, df_clean)
            inserted = 0
            for row_tuple in rows:
                cursor.execute(
                    """
                    INSERT INTO ml_predictions
                    (source_event_id, coin_id, price_usd, prediction,
                     anomaly_score, is_anomaly, model_version, predicted_at)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (source_event_id) DO NOTHING
                    """,
                    row_tuple,
                )
                inserted += cursor.rowcount
            total_inserted += inserted
            print(f"{coin}: scored {len(rows)} rows, inserted {inserted} new predictions")

        conn.commit()
        print(f"\nDone! Total new predictions inserted: {total_inserted}")
        return total_inserted
    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":
    run_predictions()
