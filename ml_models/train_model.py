"""Train per-asset Isolation Forest anomaly detection models using chronological splits."""

import os
import pickle

from sklearn.ensemble import IsolationForest

from ml_models.features import FEATURE_COLS, clean_features, engineer_features, load_crypto_data

COINS = ["bitcoin", "ethereum", "solana", "dogecoin", "ripple"]
MODEL_DIR = "ml_models/saved_models"
MODEL_VERSION = "isolation_forest_v2"


def train_model_for_coin(df, contamination: float = 0.05, random_state: int = 42) -> IsolationForest:
    """Fit an Isolation Forest on the first 80% (chronological) of cleaned observations."""
    df_clean = clean_features(engineer_features(df))
    if len(df_clean) < 10:
        raise ValueError(f"Need at least 10 clean rows to train, got {len(df_clean)}")

    split_idx = max(int(len(df_clean) * 0.8), 5)
    X_train = df_clean.iloc[:split_idx][FEATURE_COLS]

    model = IsolationForest(
        n_estimators=100,
        contamination=contamination,
        random_state=random_state,
    )
    model.fit(X_train)
    return model


def train_and_save_models():
    os.makedirs(MODEL_DIR, exist_ok=True)
    for coin in COINS:
        print(f"\nTraining {MODEL_VERSION} for: {coin}")
        df = load_crypto_data(coin)
        model = train_model_for_coin(df)
        model_path = os.path.join(MODEL_DIR, f"{coin}_model.pkl")
        with open(model_path, "wb") as fh:
            pickle.dump(model, fh)
        print(f"Saved: {model_path}")
    print("\nAll models trained and saved!")


if __name__ == "__main__":
    train_and_save_models()
