WITH base AS (
    SELECT
        coin_id,
        DATE_TRUNC('hour', fetched_at) AS hour_bucket,
        price_usd,
        volume_24h,
        fetched_at,
        ROW_NUMBER() OVER (PARTITION BY coin_id, DATE_TRUNC('hour', fetched_at) ORDER BY fetched_at ASC) AS rn_open,
        ROW_NUMBER() OVER (PARTITION BY coin_id, DATE_TRUNC('hour', fetched_at) ORDER BY fetched_at DESC) AS rn_close
    FROM {{ ref('stg_crypto_events') }}
)
SELECT
    coin_id,
    hour_bucket,
    MAX(CASE WHEN rn_open = 1 THEN price_usd END) AS open_price,
    MAX(price_usd) AS high_price,
    MIN(price_usd) AS low_price,
    MAX(CASE WHEN rn_close = 1 THEN price_usd END) AS close_price,
    ROUND(AVG(price_usd), 8) AS avg_price,
    ROUND(COALESCE(STDDEV_SAMP(price_usd), 0), 8) AS volatility_std,
    ROUND(AVG(volume_24h), 2) AS avg_volume_24h,
    COUNT(*) AS sample_count
FROM base
GROUP BY coin_id, hour_bucket
