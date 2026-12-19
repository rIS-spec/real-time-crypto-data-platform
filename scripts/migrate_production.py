"""Apply the December v3 schema via the same direct endpoint as neon_production.

Default is a rehearsal. The embedded SQL's outer BEGIN and COMMIT are replaced
by the Python transaction. No demo snapshot is imported by this command.
"""
import argparse
import getpass
import hashlib
from contextlib import closing

import certifi
import psycopg2 as pg

from scripts.neon_production import HOST_SHA256, check, inspect_target, BASE

LEGACY = {"crypto_events", "ml_predictions", "pipeline_logs"}


def migrate(conn, apply):
    with conn.cursor() as cur:
        cur.execute("SET LOCAL lock_timeout='5s'; SET LOCAL statement_timeout='60s'; SET LOCAL TIME ZONE 'UTC'")
        cur.execute("SELECT current_database(),current_user")
        check(cur.fetchone() == ('neondb', 'neondb_owner'), 'Wrong database or role')
        cur.execute("""SELECT table_name FROM information_schema.tables
                       WHERE table_schema='public' AND table_type='BASE TABLE'""")
        names = {r[0] for r in cur.fetchall()}
        print('Public table count:', len(names))
        if 'fact_crypto_prices' in names:
            inspect_target(cur)
            conn.rollback()
            print('V3 already present. No migration performed.')
            return
        check(names == LEGACY, 'Unexpected schema. No migration performed.')
        cur.execute("""LOCK TABLE public.crypto_events, public.ml_predictions,
                       public.pipeline_logs IN ACCESS EXCLUSIVE MODE""")
        cur.execute("""SELECT count(*),count(DISTINCT coin_id),
                       (SELECT count(*) FROM public.ml_predictions),
                       (SELECT count(*) FROM public.pipeline_logs)
                       FROM public.crypto_events""")
        counts = cur.fetchone()
        print('Before (events, coins, predictions, logs):', counts)
        check(counts[:3] == (110, 5, 90), 'Unexpected production baseline. Stopping.')
        cur.execute(MIGRATION)
        check(inspect_target(cur) == BASE, 'Unexpected migration result')
    if apply:
        conn.commit()
        print('Production schema committed. Run the importer preview next.')
    else:
        conn.rollback()
        print('Rehearsal passed. All schema and row changes rolled back.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    host = input('Paste direct production hostname only: ').strip().lower()
    check(hashlib.sha256(host.encode()).hexdigest() == HOST_SHA256,
          'Hostname differs from the importer. No connection attempted.')
    if args.apply:
        print('Confirm the production endpoint, a fresh backup, and UTC for legacy timestamps.')
        check(input('Type MIGRATE production to commit: ') == 'MIGRATE production', 'Cancelled')
    pw = getpass.getpass('Neon production password (hidden): ')
    check(pw, 'Missing password')
    with closing(pg.connect(host=host, port=5432, dbname='neondb', user='neondb_owner',
                            password=pw, sslmode='verify-full', sslrootcert=certifi.where(),
                            connect_timeout=20)) as conn:
        migrate(conn, args.apply)


# Schema migration embedded to avoid editing or executing the wrong SQL file.
MIGRATION = r"""
SET LOCAL search_path = public, pg_catalog;
SET LOCAL TIME ZONE 'UTC';
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

LOCK TABLE public.crypto_events, public.ml_predictions, public.pipeline_logs
    IN ACCESS EXCLUSIVE MODE;

CREATE TEMP TABLE _v3_before ON COMMIT DROP AS
SELECT (SELECT count(*) FROM public.crypto_events) AS events,
       (SELECT count(*) FROM public.ml_predictions) AS predictions,
       (SELECT count(*) FROM public.pipeline_logs) AS logs;

DO $check$
BEGIN
    IF (SELECT events FROM _v3_before) < 110 OR
       (SELECT count(DISTINCT coin_id) FROM public.crypto_events) < 5 THEN
        RAISE EXCEPTION 'Expected the existing 110+ observations and 5+ coins. Check the selected database and branch.';
    END IF;
    IF EXISTS (SELECT FROM crypto_events WHERE coin_id IS NULL OR price_usd IS NULL
               OR price_usd <= 0 OR fetched_at IS NULL OR NOT isfinite(fetched_at)) THEN
        RAISE EXCEPTION 'Inspect invalid or incomplete crypto_events records before migrating.';
    END IF;
    IF EXISTS (SELECT FROM ml_predictions WHERE coin_id IS NULL OR price_usd IS NULL OR prediction IS NULL) THEN
        RAISE EXCEPTION 'Legacy predictions are missing a required v3 value. Inspect them before migrating.';
    END IF;
END $check$;

-- Only convert timestamps that lack a timezone. Preserve aware timestamps.
DO $dates$
DECLARE
    legacy_zone constant text := 'UTC';
    r record;
    typ text;
BEGIN
    FOR r IN SELECT * FROM (VALUES
        ('crypto_events','fetched_at'),('crypto_events','processed_at'),
        ('ml_predictions','predicted_at'),('pipeline_logs','started_at'),
        ('pipeline_logs','finished_at')) AS cols(tbl,col)
    LOOP
        SELECT data_type INTO typ FROM information_schema.columns
          WHERE table_schema='public' AND table_name=r.tbl AND column_name=r.col;
        IF typ='timestamp without time zone' THEN
            EXECUTE format('ALTER TABLE public.%I ALTER COLUMN %I TYPE timestamptz USING %I AT TIME ZONE %L',
                            r.tbl,r.col,r.col,legacy_zone);
        ELSIF typ IS DISTINCT FROM 'timestamp with time zone' THEN
            RAISE EXCEPTION 'Unexpected or missing timestamp column %.%', r.tbl,r.col;
        END IF;
    END LOOP;
END $dates$;

ALTER TABLE crypto_events ADD COLUMN IF NOT EXISTS event_id varchar(64);
-- The supplied DDL does not specify the producer's ID algorithm. Give legacy
-- observations stable, namespaced SHA-256 IDs. Never replace an assigned ID.
UPDATE crypto_events
SET event_id = encode(sha256(convert_to('legacy:crypto_events:' || id::text,'UTF8')),'hex')
WHERE event_id IS NULL OR btrim(event_id)='';
CREATE UNIQUE INDEX IF NOT EXISTS crypto_events_event_id_key ON crypto_events(event_id);

ALTER TABLE crypto_events ALTER COLUMN price_usd SET NOT NULL;
DO $price$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid='public.crypto_events'::regclass
                   AND conname='crypto_events_price_usd_check') THEN
        ALTER TABLE crypto_events ADD CONSTRAINT crypto_events_price_usd_check CHECK(price_usd>0);
    END IF;
END $price$;

-- Scores are not probabilities. Preserve confidence, leave unknown historical
-- scores and event links NULL, and set the v3 model default for new rows only.
ALTER TABLE ml_predictions
    ADD COLUMN IF NOT EXISTS source_event_id varchar(64),
    ADD COLUMN IF NOT EXISTS anomaly_score decimal(10,6),
    ALTER COLUMN coin_id SET NOT NULL,
    ALTER COLUMN price_usd SET NOT NULL,
    ALTER COLUMN prediction SET NOT NULL,
    ALTER COLUMN model_version SET DEFAULT 'isolation_forest_v3';
CREATE UNIQUE INDEX IF NOT EXISTS ml_predictions_source_event_id_key
    ON ml_predictions(source_event_id);

ALTER TABLE pipeline_logs ADD COLUMN IF NOT EXISTS rows_failed integer;
-- Historical failure counts are unknown. New rows default to zero.
ALTER TABLE pipeline_logs ALTER COLUMN rows_failed SET DEFAULT 0;
-- Replace only the standard legacy status constraint. Refuse unknown variants.
DO $status$
DECLARE c record;
BEGIN
    FOR c IN SELECT conname, pg_get_constraintdef(oid) AS definition
        FROM pg_constraint WHERE conrelid='public.pipeline_logs'::regclass AND contype='c'
          AND (SELECT attnum FROM pg_attribute WHERE attrelid='public.pipeline_logs'::regclass
               AND attname='status')=ANY(conkey)
    LOOP
        IF position('''partial''' in c.definition)=0 THEN
            IF c.conname <> 'pipeline_logs_status_check' OR
               c.definition NOT LIKE '%running%success%failed%' THEN
                RAISE EXCEPTION 'Review existing pipeline status constraint % before continuing.', c.conname;
            END IF;
            ALTER TABLE pipeline_logs DROP CONSTRAINT pipeline_logs_status_check;
        END IF;
    END LOOP;
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid='public.pipeline_logs'::regclass
                   AND conname='pipeline_logs_status_check') THEN
        ALTER TABLE pipeline_logs ADD CONSTRAINT pipeline_logs_status_check
            CHECK(status IN ('running','success','partial','failed'));
    END IF;
END $status$;

-- The following dimensions, new tables, indexes and views come from the supplied v3 DDL.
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
        LAG(price_usd) OVER (PARTITION BY coin_id ORDER BY fetched_at, id) AS prev_price,
        AVG(price_usd) OVER (
            PARTITION BY coin_id ORDER BY fetched_at, id
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ) AS rolling_avg_5,
        STDDEV_SAMP(price_usd) OVER (
            PARTITION BY coin_id ORDER BY fetched_at, id
            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW
        ) AS rolling_std_5,
        ROW_NUMBER() OVER (PARTITION BY coin_id ORDER BY fetched_at DESC, id DESC) AS latest_rank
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
        ROW_NUMBER() OVER (PARTITION BY coin_id ORDER BY fetched_at DESC, id DESC) AS rn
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

-- Historical price facts are copied once per event. Refuse a silent mismatch.
INSERT INTO fact_crypto_prices
    (event_id,coin_id,date_key,price_usd,price_change_24h,price_change_pct_24h,
     market_cap,volume_24h,high_24h,low_24h,fetched_at,source)
SELECT e.event_id,e.coin_id,d.date_key,e.price_usd,e.price_change_24h,e.price_change_pct_24h,
       e.market_cap,e.volume_24h,e.high_24h,e.low_24h,e.fetched_at,e.source
FROM crypto_events e
JOIN dim_date d ON d.full_date=e.fetched_at::date
WHERE NOT EXISTS (SELECT 1 FROM fact_crypto_prices f WHERE f.event_id=e.event_id)
ON CONFLICT(event_id) DO NOTHING;

DO $verify$
BEGIN
    IF EXISTS (SELECT FROM _v3_before WHERE events<>(SELECT count(*) FROM crypto_events)
           OR predictions<>(SELECT count(*) FROM ml_predictions)
           OR logs<>(SELECT count(*) FROM pipeline_logs)) THEN
        RAISE EXCEPTION 'Original table row totals changed. Rolling back.';
    END IF;
    IF EXISTS (SELECT FROM crypto_events e LEFT JOIN fact_crypto_prices f USING(event_id)
        WHERE f.event_id IS NULL OR f.coin_id IS DISTINCT FROM e.coin_id
        OR f.fetched_at IS DISTINCT FROM e.fetched_at OR f.price_usd IS DISTINCT FROM e.price_usd
        OR f.date_key IS DISTINCT FROM to_char(e.fetched_at,'YYYYMMDD')::int) THEN
        RAISE EXCEPTION 'Unmatched price fact. Check ID conflicts, dim_coin and the 2025-2028 calendar.';
    END IF;
    IF (SELECT count(DISTINCT event_id) FROM crypto_events)<>(SELECT events FROM _v3_before) THEN
        RAISE EXCEPTION 'Missing or duplicate event IDs.';
    END IF;
END $verify$;
"""

if __name__ == '__main__':
    try:
        main()
    except pg.Error as exc:
        raise SystemExit(f'Database error {exc.pgcode or "connection"}: '
                         + (exc.diag.message_primary or 'Check connection and preview again.')) from None
    except ValueError as exc:
        raise SystemExit(str(exc)) from None
