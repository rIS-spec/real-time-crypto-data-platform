SELECT
    event_id,
    LOWER(TRIM(coin_id)) AS coin_id,
    UPPER(TRIM(symbol)) AS symbol,
    price_usd,
    price_change_24h,
    price_change_pct_24h,
    market_cap,
    volume_24h,
    high_24h,
    low_24h,
    fetched_at,
    source
FROM {{ source('raw', 'crypto_events') }}
WHERE price_usd > 0
  AND coin_id IS NOT NULL
  AND event_id IS NOT NULL
