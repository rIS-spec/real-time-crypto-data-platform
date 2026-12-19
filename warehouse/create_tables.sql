-- REAL-TIME CRYPTO MARKET INTELLIGENCE & ANOMALY DETECTION PLATFORM (v3.0)
-- Full Star Schema + Bronze/Silver/Gold support + Auth/Watchlist/Alerts
-- Safe to run repeatedly (idempotent DDL).

-- =========================================================================
-- DIMENSIONS
-- =========================================================================
CREATE TABLE IF NOT EXISTS dim_coin (
    coin_id             VARCHAR(50) PRIMARY KEY,
    coin_name           VARCHAR(100) NOT NULL,
    symbol              VARCHAR(20) NOT NULL,
    category            VARCHAR(50) DEFAULT 'cryptocurrency',
    is_active           BOOLEAN DEFAULT TRUE,
    created_at          TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO dim_coin (coin_id, coin_name, symbol, category) VALUES
    ('bitcoin',  'Bitcoin',  'BTC',  'layer-1'),
    ('ethereum', 'Ethereum', 'ETH',  'layer-1'),
    ('solana',   'Solana',   'SOL',  'layer-1'),
    ('ripple',   'XRP',      'XRP',  'payments'),
    ('dogecoin', 'Dogecoin', 'DOGE', 'meme')
ON CONFLICT (coin_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS dim_date (
    date_key            INTEGER PRIMARY KEY,         -- YYYYMMDD
    full_date           DATE NOT NULL UNIQUE,
    year                SMALLINT NOT NULL,
    quarter             SMALLINT NOT NULL,
    month               SMALLINT NOT NULL,
    day                 SMALLINT NOT NULL,
    day_of_week         SMALLINT NOT NULL,           -- 0=Sun .. 6=Sat
    is_weekend          BOOLEAN NOT NULL
);

INSERT INTO dim_date (date_key, full_date, year, quarter, month, day, day_of_week, is_weekend)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER,
    d::DATE,
    EXTRACT(YEAR FROM d)::SMALLINT,
    EXTRACT(QUARTER FROM d)::SMALLINT,
    EXTRACT(MONTH FROM d)::SMALLINT,
    EXTRACT(DAY FROM d)::SMALLINT,
    EXTRACT(DOW FROM d)::SMALLINT,
    EXTRACT(DOW FROM d) IN (0, 6)
FROM GENERATE_SERIES(DATE '2025-01-01', DATE '2028-12-31', INTERVAL '1 day') AS d
ON CONFLICT (date_key) DO NOTHING;

-- =========================================================================
-- SILVER LAYER: crypto_events (backward-compatible) & fact_crypto_prices
-- =========================================================================
CREATE TABLE IF NOT EXISTS crypto_events (
    id                  SERIAL PRIMARY KEY,
    event_id            VARCHAR(64) UNIQUE,
    coin_id             VARCHAR(50) NOT NULL,
    coin_name           VARCHAR(100),
    symbol              VARCHAR(20),
    price_usd           DECIMAL(20,8) NOT NULL CHECK (price_usd > 0),
    price_change_24h    DECIMAL(20,8),
    price_change_pct_24h DECIMAL(10,4),
    market_cap          DECIMAL(25,2),
    volume_24h          DECIMAL(25,2),
    high_24h            DECIMAL(20,8),
    low_24h             DECIMAL(20,8),
    fetched_at          TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    processed_at        TIMESTAMP WITH TIME ZONE,
    source              VARCHAR(50) DEFAULT 'coingecko'
);

CREATE TABLE IF NOT EXISTS fact_crypto_prices (
    id                  BIGSERIAL PRIMARY KEY,
    event_id            VARCHAR(64) UNIQUE NOT NULL,
    coin_id             VARCHAR(50) NOT NULL REFERENCES dim_coin(coin_id),
    date_key            INTEGER REFERENCES dim_date(date_key),
    price_usd           DECIMAL(20,8) NOT NULL CHECK (price_usd > 0),
    price_change_24h    DECIMAL(20,8),
    price_change_pct_24h DECIMAL(10,4),
    market_cap          DECIMAL(25,2),
    volume_24h          DECIMAL(25,2),
    high_24h            DECIMAL(20,8),
    low_24h             DECIMAL(20,8),
    fetched_at          TIMESTAMP WITH TIME ZONE NOT NULL,
    source              VARCHAR(50) DEFAULT 'coingecko'
);

-- =========================================================================
-- GOLD LAYER: Hourly & Daily Market Facts + Anomalies
-- =========================================================================
CREATE TABLE IF NOT EXISTS fact_hourly_market (
    coin_id             VARCHAR(50) NOT NULL REFERENCES dim_coin(coin_id),
    hour_bucket         TIMESTAMP WITH TIME ZONE NOT NULL,
    open_price          DECIMAL(20,8),
    high_price          DECIMAL(20,8),
    low_price           DECIMAL(20,8),
    close_price         DECIMAL(20,8),
    avg_price           DECIMAL(20,8),
    volatility_std      DECIMAL(20,8),
    avg_volume_24h      DECIMAL(25,2),
    sample_count        INTEGER NOT NULL,
    updated_at          TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (coin_id, hour_bucket)
);

CREATE TABLE IF NOT EXISTS fact_daily_market (
    coin_id             VARCHAR(50) NOT NULL REFERENCES dim_coin(coin_id),
    date_key            INTEGER NOT NULL REFERENCES dim_date(date_key),
    open_price          DECIMAL(20,8),
    high_price          DECIMAL(20,8),
    low_price           DECIMAL(20,8),
    close_price         DECIMAL(20,8),
    avg_price           DECIMAL(20,8),
    daily_return_pct    DECIMAL(10,4),
    volatility_std      DECIMAL(20,8),
    max_drawdown_pct    DECIMAL(10,4),
    sample_count        INTEGER NOT NULL,
    updated_at          TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (coin_id, date_key)
);

CREATE TABLE IF NOT EXISTS ml_predictions (
    id                  SERIAL PRIMARY KEY,
    source_event_id     VARCHAR(64) UNIQUE,
    coin_id             VARCHAR(50) NOT NULL,
    price_usd           DECIMAL(20,8) NOT NULL,
    prediction          VARCHAR(50) NOT NULL,
    anomaly_score       DECIMAL(10,6),
    is_anomaly          BOOLEAN DEFAULT FALSE,
    anomaly_type        VARCHAR(100),
    model_version       VARCHAR(50) DEFAULT 'isolation_forest_v3',
    predicted_at        TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fact_anomalies (
    id                  BIGSERIAL PRIMARY KEY,
    source_event_id     VARCHAR(64) NOT NULL,
    coin_id             VARCHAR(50) NOT NULL REFERENCES dim_coin(coin_id),
    model_name          VARCHAR(64) NOT NULL,
    anomaly_score       DECIMAL(10,6),
    is_anomaly          BOOLEAN NOT NULL,
    price_usd           DECIMAL(20,8) NOT NULL,
    predicted_at        TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (source_event_id, model_name)
);

-- =========================================================================
-- OBSERVABILITY & DATA QUALITY
-- =========================================================================
CREATE TABLE IF NOT EXISTS pipeline_logs (
    id                  SERIAL PRIMARY KEY,
    pipeline_name       VARCHAR(100) NOT NULL,
    task_name           VARCHAR(100) NOT NULL,
    status              VARCHAR(20) CHECK (status IN ('running', 'success', 'partial', 'failed')),
    started_at          TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    finished_at         TIMESTAMP WITH TIME ZONE,
    duration_seconds    DECIMAL(10,2),
    rows_processed      INTEGER DEFAULT 0,
    rows_failed         INTEGER DEFAULT 0,
    error_message       TEXT,
    dag_run_id          VARCHAR(200)
);

CREATE TABLE IF NOT EXISTS data_quality_logs (
    id                  SERIAL PRIMARY KEY,
    source_topic        VARCHAR(100),
    coin_id             VARCHAR(50),
    error_reason        TEXT NOT NULL,
    raw_payload         TEXT,
    kafka_partition     INTEGER,
    kafka_offset        BIGINT,
    logged_at           TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- =========================================================================
-- BACKEND v1: USERS, WATCHLIST, PRICE ALERTS
-- =========================================================================
CREATE TABLE IF NOT EXISTS users (
    id                  SERIAL PRIMARY KEY,
    email               VARCHAR(255) UNIQUE NOT NULL,
    password_hash       TEXT NOT NULL,
    full_name           VARCHAR(120),
    created_at          TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS watchlist (
    id                  SERIAL PRIMARY KEY,
    user_id             INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    coin_id             VARCHAR(50) NOT NULL,
    created_at          TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (user_id, coin_id)
);

CREATE TABLE IF NOT EXISTS price_alerts (
    id                  SERIAL PRIMARY KEY,
    user_id             INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    coin_id             VARCHAR(50) NOT NULL,
    direction           VARCHAR(10) NOT NULL CHECK (direction IN ('above', 'below')),
    target_price        DECIMAL(20,8) NOT NULL CHECK (target_price > 0),
    is_active           BOOLEAN DEFAULT TRUE,
    created_at          TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
);

-- =========================================================================
-- INDEXES
-- =========================================================================
CREATE INDEX IF NOT EXISTS idx_crypto_coin_id       ON crypto_events(coin_id);
CREATE INDEX IF NOT EXISTS idx_crypto_fetched_at    ON crypto_events(fetched_at DESC);
CREATE INDEX IF NOT EXISTS idx_crypto_coin_fetched  ON crypto_events(coin_id, fetched_at DESC);
CREATE INDEX IF NOT EXISTS idx_fact_prices_coin_ts  ON fact_crypto_prices(coin_id, fetched_at DESC);
CREATE INDEX IF NOT EXISTS idx_pipeline_status      ON pipeline_logs(status);
CREATE INDEX IF NOT EXISTS idx_dq_logged_at         ON data_quality_logs(logged_at DESC);
CREATE INDEX IF NOT EXISTS idx_predictions_anomaly  ON ml_predictions(is_anomaly);
CREATE INDEX IF NOT EXISTS idx_fact_anomalies_coin  ON fact_anomalies(coin_id, is_anomaly);

-- =========================================================================
-- GOLD ANALYTICAL VIEWS
-- =========================================================================
CREATE OR REPLACE VIEW vw_coin_analytics AS
WITH ordered AS (
    SELECT
        coin_id,
        symbol,
        price_usd,
        price_change_pct_24h,
        volume_24h,
        fetched_at,
        LAG(price_usd) OVER (PARTITION BY coin_id ORDER BY fetched_at) AS prev_price,
        AVG(price_usd) OVER (
            PARTITION BY coin_id ORDER BY fetched_at
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ) AS rolling_avg_5,
        STDDEV_SAMP(price_usd) OVER (
            PARTITION BY coin_id ORDER BY fetched_at
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ) AS rolling_std_5,
        ROW_NUMBER() OVER (PARTITION BY coin_id ORDER BY fetched_at DESC) AS latest_rank
    FROM crypto_events
)
SELECT
    coin_id,
    symbol,
    price_usd,
    prev_price,
    CASE
        WHEN prev_price IS NOT NULL AND prev_price > 0
        THEN ROUND(((price_usd - prev_price) / prev_price) * 100.0, 4)
        ELSE NULL
    END AS step_return_pct,
    ROUND(rolling_avg_5, 8) AS rolling_avg_5,
    ROUND(rolling_std_5, 8) AS rolling_std_5,
    price_change_pct_24h,
    volume_24h,
    fetched_at,
    (latest_rank = 1) AS is_latest
FROM ordered;

CREATE OR REPLACE VIEW vw_market_summary AS
WITH ranked AS (
    SELECT
        coin_id,
        symbol,
        price_usd,
        price_change_pct_24h,
        fetched_at,
        ROW_NUMBER() OVER (PARTITION BY coin_id ORDER BY fetched_at DESC) AS rn
    FROM crypto_events
)
SELECT
    e.coin_id,
    MAX(CASE WHEN r.rn = 1 THEN r.symbol END) AS symbol,
    MAX(CASE WHEN r.rn = 1 THEN r.price_usd END) AS latest_price,
    ROUND(AVG(e.price_usd), 8) AS avg_price,
    MIN(e.price_usd) AS min_price,
    MAX(e.price_usd) AS max_price,
    ROUND(COALESCE(STDDEV_SAMP(e.price_usd), 0), 8) AS volatility_std,
    MAX(CASE WHEN r.rn = 1 THEN r.price_change_pct_24h END) AS latest_change_pct_24h,
    COUNT(*) AS sample_count,
    MAX(e.fetched_at) AS last_updated
FROM crypto_events e
LEFT JOIN ranked r
    ON e.coin_id = r.coin_id AND r.rn = 1
GROUP BY e.coin_id;