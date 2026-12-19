"""Offline demo scorer. Run python -m ml_models.demo_score from the repo root.

Read-only PostgreSQL input. No saved models, predictions or settings are changed.
--export writes a NEW CSV for the demo. --self-test uses only synthetic data.
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest

COINS = ("bitcoin", "dogecoin", "ethereum", "ripple", "solana")
VERSION = "iforest_hourly_walk_v1"
WARMUP = 168  # first week including feature history
BLOCK = 24  # refit after each group of 24 unseen hours
QUERY = """
SELECT event_id, coin_id, fetched_at, price_usd, source
FROM public.fact_crypto_prices
WHERE source IN ('coingecko', 'coingecko_backfill')
ORDER BY coin_id, fetched_at, event_id
"""


def read_local():
    import psycopg2
    from api_service.config import get_settings

    conn = psycopg2.connect(get_settings().POSTGRES_URL, connect_timeout=8)
    try:
        if conn.info.host not in ('localhost', '127.0.0.1', '::1') or conn.info.dbname != 'data_platform':
            raise ValueError("Expected local data_platform. Check your environment.")
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute(QUERY)
            return pd.DataFrame(cur.fetchall(), columns=[d.name for d in cur.description])
    finally:
        conn.close()


def hourly(raw):
    data = raw.loc[raw.source.isin(['coingecko', 'coingecko_backfill'])].copy()
    data['fetched_at'] = pd.to_datetime(data.fetched_at, utc=True, errors='raise')
    data['price_usd'] = pd.to_numeric(data.price_usd, errors='raise')
    if data.empty or data.isna().any().any() or data.event_id.duplicated().any():
        raise ValueError("Empty data, missing values or duplicate event IDs")
    if (data.price_usd <= 0).any() or not np.isfinite(data.price_usd).all():
        raise ValueError("Invalid prices")
    data['hour'] = data.fetched_at.dt.floor('h')
    return (data.sort_values(['coin_id', 'fetched_at', 'event_id'])
            .drop_duplicates(['coin_id', 'hour'], keep='last').reset_index(drop=True))


def features(price):
    # At each observation only current and earlier prices are available.
    log_price = np.log(price.astype(float))
    change = log_price.diff()
    past = change.shift(1).rolling(24)
    std = past.std().clip(lower=1e-8)
    return pd.DataFrame({
        'return_1h': change,
        'return_5h': log_price.diff(5),
        'return_24h': log_price.diff(24),
        'volatility_6h': change.rolling(6).std(),
        'volatility_24h': change.rolling(24).std(),
        'return_z': (change - past.mean()) / std,
    })


def score_coin(frame):
    frame = frame.reset_index(drop=True)
    if frame.coin_id.nunique() != 1 or len(frame) <= WARMUP:
        raise ValueError("Need one coin and more than 168 hourly observations")
    if not frame.hour.diff().iloc[1:].eq(pd.Timedelta(hours=1)).all():
        raise ValueError(f"Hourly gap for {frame.coin_id.iloc[0]}. Inspect backfill before scoring.")
    x = features(frame.price_usd)
    if not np.isfinite(x.iloc[25:].to_numpy()).all():
        raise ValueError("Non-finite features after warm-up")
    chunks = []
    for start in range(WARMUP, len(frame), BLOCK):
        train = x.iloc[25:start]
        test = x.iloc[start:start + BLOCK]
        model = IsolationForest(n_estimators=100, contamination=0.05, random_state=42)
        model.fit(train)
        scores = model.decision_function(test)
        rows = frame.loc[test.index, ['event_id', 'coin_id', 'fetched_at', 'price_usd']].copy()
        rows = rows.rename(columns={'event_id': 'source_event_id'})
        rows['trained_through'] = frame.fetched_at.iloc[start - 1]
        rows['anomaly_score'] = scores  # negative = anomaly, not a probability
        rows['is_anomaly'] = scores < 0
        rows['prediction'] = np.where(rows.is_anomaly, 'anomaly', 'normal')
        rows['model_version'] = VERSION
        chunks.append(rows)
    return pd.concat(chunks, ignore_index=True)


def self_test():
    rng = np.random.default_rng(42)
    n = WARMUP + BLOCK + 3
    raw = pd.DataFrame(dict(event_id=[str(i) for i in range(n)], coin_id='bitcoin',
                            fetched_at=pd.date_range('2026-01-01', periods=n, freq='h', tz='UTC'),
                            price_usd=100 * np.exp(rng.normal(0, 0.01, n).cumsum()),
                            source='coingecko_backfill'))
    extra = raw.iloc[[0]].copy()
    extra['event_id'] = 'later'
    extra['fetched_at'] += pd.Timedelta(minutes=10)
    dirty = pd.concat([raw, extra, extra.assign(source='load_test:1', price_usd=9999),
                       extra.assign(source='dlq_test:1', price_usd=0)])
    data = hourly(dirty.sample(frac=1, random_state=7))
    assert len(data) == n and data.event_id.iloc[0] == 'later'
    scored = score_coin(data)
    assert len(scored) == n - WARMUP and scored.source_event_id.is_unique
    assert (scored.trained_through < scored.fetched_at).all()
    assert (scored.is_anomaly == (scored.anomaly_score < 0)).all()
    changed = data.copy()
    changed.loc[n - 1, 'price_usd'] *= 5
    pd.testing.assert_frame_equal(scored.iloc[:-1], score_coin(changed).iloc[:-1])
    try:
        score_coin(data.drop(index=100))
    except ValueError as exc:
        assert 'Hourly gap' in str(exc)
    else:
        raise AssertionError("Gap went undetected")
    print("PASS: source filtering, hourly selection, warm-up, score signs, past-only training and gap detection")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument('--self-test', action='store_true')
    group.add_argument('--export', type=Path, metavar='NEW_CSV')
    args = parser.parse_args()
    if args.self_test:
        self_test()
        return
    raw = read_local()
    data = hourly(raw)
    if set(data.coin_id) != set(COINS):
        raise ValueError("Expected exactly the five demo coins")
    print(f"Eligible observations: {len(raw)} | UTC hourly samples: {len(data)}")
    results = []
    for coin in COINS:
        subset = data[data.coin_id == coin]
        rows = score_coin(subset)
        results.append(rows)
        print(f"{coin}: hours={len(subset)}, scored={len(rows)}, "
              f"flagged={rows.is_anomaly.sum()} ({rows.is_anomaly.mean():.2%})")
    out = pd.concat(results, ignore_index=True)
    print(f"Total scored: {len(out)} | flagged: {out.is_anomaly.sum()} ({out.is_anomaly.mean():.2%})")
    if args.export:
        out.to_csv(args.export, index=False, mode='x')
        print(f"Created {args.export}")
    else:
        print("Preview only. No files or database records written.")


if __name__ == '__main__':
    main()
